"""Interior-session hole fill for the price-cache refresh (alpha-engine-config-I11553).

``collectors/prices.py::_refresh_stale`` replaces each ticker's
``reference/price_cache/{T}.parquet`` wholesale with a fresh 10-year vendor
answer. Its two write guards look only at the ENDS of that answer: the
short-fetch guard at the row count (and only under 400 rows), the behind-fetch
guard (alpha-engine-config-I11467) at the last bar. Neither sees a session
missing from the MIDDLE of an otherwise current series.

Measured 2026-09-24: the 2026-09-23 00:10Z / 01:44Z weekly rehearsal
overwrote the cache with series ending 2026-09-21 (the I11467 case), and every
refresh after it (2026-09-23T20:07Z, 2026-09-24T20:07Z and 20:12Z) answered
``[..., 09-21, 09-23, 09-24]`` for 837 of the ~930 cached tickers — a
2512-row series one session short, which no guard reads as short. D21
(``market_data/close_history/``) rebuilds from this cache every run, so its
live artifact carried 2026-09-22 for 95 of 955 symbols. Polygon's
``staging/daily_closes/2026-09-22.parquet`` (D19) held all 932 that day, and
matched the vendor's own 09-21 / 09-23 closes to a median 2e-8.

:class:`SessionHoleFiller` closes that hole before the upload:

* **Detection** is calendar-only and costs no S3 read: an NYSE session
  strictly between a series' first and last bar that the series does not
  carry is a hole. A current, complete answer therefore pays nothing.
* **Sources**, in order: the D19 ``staging/daily_closes/{session}.parquet``
  row (the fleet's canonical EOD record, shared across every holed ticker,
  so one GET per holed session per run), then the ticker's own current cache
  parquet (so a bar filled once is CARRIED FORWARD by every later refresh —
  ``staging/`` expires after 7 days, and a vendor that never restores the
  session would otherwise re-open the hole the day the staging file went).
  Under a shadow root both sources also look in the shadow's own earlier
  daily roots (``collectors.shadow_earlier_roots``, alpha-engine-config-I11577
  / I11582), since a fresh root holds neither; v1's live keys are never read.
* **Basis.** The cache is dividend-adjusted (``auto_adjust=True``); neither
  source need be on the fetch's current basis. Each filled bar is rescaled by
  ``fetched.Close / source.Close`` measured on the hole's two neighbouring
  sessions, and the fill is REFUSED when those two factors disagree by more
  than :data:`HOLE_FILL_FACTOR_AGREEMENT` — the signature of a corporate
  action adjacent to the hole, where a single factor would be wrong on one
  side. The error in any filled bar is bounded by that tolerance.
* **Recording.** One aggregated WARNING per run names what was filled and
  from where; one aggregated record names what could not be filled, at ERROR
  when any unfilled hole is recent enough that a source should still exist
  (:data:`HOLE_ALERT_TRADING_DAYS`), else at WARNING (a long-standing gap such
  as a listing transfer, which no source here can fill).

An unfilled hole never blocks the upload: refusing would freeze the ticker's
cache at an older last bar, and D21 then routes a stale ticker to a yfinance
gap-fill that carries the same hole.
"""

from __future__ import annotations

import io
import json
import logging
import math
from collections import Counter
from collections.abc import Iterator
from datetime import date, timedelta
from typing import Any, cast

import pandas as pd

logger = logging.getLogger(__name__)

#: D19's per-session EOD snapshot (``collectors/daily_closes.py``), indexed by ticker.
DAILY_CLOSES_PREFIX = "staging/daily_closes/"

#: The persisted polygon corporate-action scan for a session
#: (``corporate_actions.scan_manifest.KEY_TEMPLATE``): splits and cash dividends
#: going ex on it. Read only when a hole's two basis factors disagree.
CORPORATE_ACTION_SCAN_KEY = "corporate_actions/scans/{day}.json"

#: Max relative disagreement between the basis factor measured on the session
#: before the hole and the one after it. Wider than the vendor-vs-polygon noise
#: (median 2e-8, p99 6e-8 on 2026-09-21/23), narrower than any dividend worth
#: correcting: a filled bar is never further than this from the right basis.
HOLE_FILL_FACTOR_AGREEMENT = 1e-3

#: Below this distance from 1, a basis factor's effect on volume is immaterial
#: (smaller than any stock dividend and than two volume feeds' own disagreement),
#: so volume is carried unchanged without asking the neighbours.
_VOLUME_IMMATERIAL = 0.005


def _volume_scale(k: float, volume_ratios: "list[float]") -> "float | None":
    """Factor to multiply a source bar's volume by to put it on the fetch's
    basis, or None when the evidence cannot say.

    The kind of change behind the price factor ``k`` decides it, not its size: a
    split or stock dividend divides volume by ``k``, a cash dividend leaves it.
    Volume is never dividend-adjusted, so each neighbour's own
    ``fetched.Volume / source.Volume`` tells the two apart: it is 1 for a cash
    dividend (or the same basis) and ``1/k`` for a share-count change. An answer
    is taken only when every usable ratio is clearly nearer it, in log distance
    less than half the distance to the other answer and inside the gap between
    them. A 5% stock dividend restated into the cache
    (``collectors.price_cache_splits``) is the case a size rule missed: kept
    unchanged and then restated again on every refresh, the carried-forward
    volume grew 5% a run (CBSH 2026-11-30).

    When the ratios settle nothing (none usable, mixed, or near neither), it
    returns None, whatever the size of ``k``: a spin-off moves price by as much
    as a split (100:239, GE 1.25) without changing the share count, and
    guessing is how the CBSH volume grew.
    """
    if k <= 0 or not math.isfinite(k):
        return None
    if abs(k - 1.0) < _VOLUME_IMMATERIAL:
        return 1.0
    gap = abs(math.log(k))
    picks: set[str] = set()
    for r in volume_ratios:
        if not (math.isfinite(r) and r > 0):
            picks.add("unusable")
            continue
        to_one = abs(math.log(r))
        to_split = abs(math.log(r * k))
        if to_one < 0.5 * to_split and to_one < gap:
            picks.add("keep")
        elif to_split < 0.5 * to_one and to_split < gap:
            picks.add("split")
        else:
            picks.add("unclear")
    if picks == {"keep"}:
        return 1.0
    if picks == {"split"}:
        return 1.0 / k
    return None

#: An unfilled hole this many NYSE sessions old or newer pages at ERROR: the
#: D19 staging file for it should still exist (``staging/`` expires after 7
#: calendar days), so a miss is a defect, not a known historical gap.
HOLE_ALERT_TRADING_DAYS = 5

#: Under a shadow root, how many of the shadow's own earlier daily roots (the
#: NYSE sessions before its trading day, newest first) are searched for a
#: session's canonical ``staging/daily_closes`` file (alpha-engine-config-I11577)
#: and for a ticker's cache parquet to carry a filled bar forward from
#: (alpha-engine-config-I11582). Matches :data:`HOLE_ALERT_TRADING_DAYS`: an
#: older root has expired with the rest of ``staging/``.
SHADOW_ROOT_LOOKBACK_SESSIONS = HOLE_ALERT_TRADING_DAYS

_PRICE_COLS = ("Open", "High", "Low", "Close")
_SAMPLE = 20


def _session_dates(start: date, end: date) -> list[date]:
    """NYSE sessions in ``[start, end]``, clamped to the calendar's coverage.

    A date before the krepis holiday table's first year cannot be classified
    (every weekday would read as a session), so the scan starts there instead.
    """
    from nousergon_lib.dates import is_trading_day

    try:
        from krepis.trading_calendar import NYSE_CALENDAR_COVERS_FROM
    except ImportError:  # pinned krepis predates the coverage constant
        NYSE_CALENDAR_COVERS_FROM = date(2016, 1, 1)
    first = max(start, NYSE_CALENDAR_COVERS_FROM)
    days = (first + timedelta(days=i) for i in range((end - first).days + 1))
    return [d for d in days if is_trading_day(d)]


def _s3_error_code(exc: Exception) -> str | None:
    response = getattr(exc, "response", None)
    if not isinstance(response, dict):
        return None
    error = cast("dict[str, object]", response).get("Error")
    if not isinstance(error, dict):
        return None
    code = cast("dict[str, object]", error).get("Code")
    return code if isinstance(code, str) else None


def _is_missing(exc: Exception) -> bool:
    """True when ``exc`` means "no such S3 object" and nothing else."""
    return _s3_error_code(exc) in {"NoSuchKey", "404"} or type(exc).__name__.lstrip("_") == "NoSuchKey"


def _index_dates(index: pd.Index) -> list[date]:
    idx = pd.to_datetime(pd.Index(index))
    if getattr(idx, "tz", None) is not None:
        idx = idx.tz_convert("UTC").tz_localize(None)
    return [ts.date() for ts in idx.normalize()]


def _ratio(fetched: pd.DataFrame, source: pd.DataFrame, f_ts: object, s_ts: object, col: str) -> float:
    """``fetched[col] / source[col]`` on one neighbour, or NaN when either is unusable."""
    if col not in fetched.columns or col not in source.columns:
        return float("nan")
    try:
        f_val = float(cast("float", fetched.at[f_ts, col]))
        s_val = float(cast("float", source.at[s_ts, col]))
    except (TypeError, ValueError, KeyError):
        return float("nan")
    if not (math.isfinite(f_val) and math.isfinite(s_val)) or f_val <= 0 or s_val <= 0:
        return float("nan")
    return f_val / s_val


class SessionHoleFiller:
    """Fill interior NYSE-session holes in a fetched price-cache frame.

    One instance per ``_refresh_stale`` call: it memoises the D19 staging
    frames across tickers and accumulates what it filled for :meth:`report`.
    """

    def __init__(
        self,
        s3: Any,
        bucket: str,
        *,
        window_start: date,
        expected_last: date,
        cache_keys: "Any" = None,
        skip: "frozenset[str] | set[str]" = frozenset(),
    ) -> None:
        self._s3 = s3
        self._bucket = bucket
        self._cache_keys = cache_keys  # ticker -> [candidate price-cache keys]
        self._skip = frozenset(skip)
        self._expected_last = expected_last
        try:
            self._sessions = _session_dates(window_start, expected_last)
        except Exception as exc:  # noqa: BLE001 - a calendar miss must not block the refresh
            logger.warning(
                "price_cache hole scan disabled this run: the NYSE calendar could "
                "not resolve %s..%s (%s) — interior-session holes will NOT be "
                "detected (alpha-engine-config-I11553)",
                window_start, expected_last, exc,
            )
            self._sessions = []
        recent = self._sessions[-HOLE_ALERT_TRADING_DAYS:]
        self._alert_from = recent[0] if recent else expected_last
        self._daily_closes: dict[date, "pd.DataFrame | None"] = {}
        self._scans: "dict[date, frozenset[tuple[str, date]] | None]" = {}
        self.filled: dict[str, dict[date, str]] = {}
        self.unfilled: dict[str, dict[date, str]] = {}
        # {ticker: {session: k}}: filled with price only, volume left empty.
        self.volume_refused: dict[str, dict[date, float]] = {}
        self._volume_refused_k: "float | None" = None

    # ── detection ────────────────────────────────────────────────────────
    def holes(self, index: pd.Index) -> list[date]:
        """NYSE sessions strictly inside ``index``'s span that it does not carry."""
        dates = _index_dates(index)
        if len(dates) < 2 or not self._sessions:
            return []
        present = set(dates)
        first, last = min(dates), max(dates)
        return [s for s in self._sessions if first < s < last and s not in present]

    # ── sources ──────────────────────────────────────────────────────────
    def _read_daily_closes(self, key: str, session: date) -> "pd.DataFrame | None":
        try:
            obj = self._s3.get_object(Bucket=self._bucket, Key=key)
            frame = pd.read_parquet(io.BytesIO(obj["Body"].read()))
            if "ticker" in frame.columns:
                frame = frame.set_index("ticker")
            return frame[~frame.index.duplicated(keep="last")]
        except Exception as exc:  # noqa: BLE001 - an absent source is an unfilled hole, recorded
            # Expired staging (7-day lifecycle) is the ordinary case for an old
            # hole and is summarised by report(); anything else is a read fault.
            (logger.info if _is_missing(exc) else logger.warning)(
                "price_cache hole fill: s3://%s/%s unavailable (%s: %s) — holes on "
                "%s need another source",
                self._bucket, key, type(exc).__name__, exc, session,
            )
            return None

    def _staging_frame(self, session: date) -> "pd.DataFrame | None":
        """D19's canonical closes for ``session``, memoised across tickers.

        Under a shadow root, ``staging/daily_closes/`` is run state
        (``shadow.interceptor.OWN_STATE_KEY_PATTERNS``), so the plain read
        resolves to the CURRENT root's copy — on a fresh same-day root, the D19
        window pass's own yfinance-only rewrite, with none of the polygon rows
        v1's live file keeps. On 2026-09-24 that file carried 835 tickers'
        2026-09-21 closes stamped 2026-09-22, and this filler published them
        (alpha-engine-config-I11577). The copy is therefore coalesced with the
        shadow's OWN earlier roots' copies
        (``collectors.shadow_earlier_roots.with_earlier_shadow_roots``, shared
        with D19's merge base, alpha-engine-config-I11582). v1's live file is
        never read: a guard-baseline read may decide whether to publish, never
        supply what is published.
        """
        if session in self._daily_closes:
            return self._daily_closes[session]
        from collectors.shadow_earlier_roots import with_earlier_shadow_roots

        key = f"{DAILY_CLOSES_PREFIX}{session.isoformat()}.parquet"
        frame = with_earlier_shadow_roots(
            self._read_daily_closes(key, session), key, session,
            lambda earlier: self._read_daily_closes(earlier, session),
            lookback=SHADOW_ROOT_LOOKBACK_SESSIONS,
        )
        self._daily_closes[session] = frame
        return frame

    def _staging_bars(self, ticker: str, sessions: "list[date]") -> "pd.DataFrame | None":
        rows = {}
        for s in sessions:
            frame = self._staging_frame(s)
            if frame is None or ticker not in frame.index:
                continue
            rows[pd.Timestamp(s)] = frame.loc[ticker]
        if not rows:
            return None
        return pd.DataFrame.from_dict(rows, orient="index")

    def _read_cached(self, key: str, ticker: str, *, own_state: bool) -> "pd.DataFrame | None":
        from shadow.interceptor import own_state_reads

        try:
            if own_state:
                with own_state_reads():
                    obj = self._s3.get_object(Bucket=self._bucket, Key=key)
            else:
                obj = self._s3.get_object(Bucket=self._bucket, Key=key)
            df = pd.read_parquet(io.BytesIO(obj["Body"].read()))
        except Exception as exc:  # noqa: BLE001 - missing/unreadable -> next source, recorded below
            logger.info(
                "price_cache hole fill: cached parquet %s not usable for %s (%s)",
                key, ticker, type(exc).__name__,
            )
            return None
        df.index = pd.DatetimeIndex([pd.Timestamp(d) for d in _index_dates(df.index)])
        return df[~df.index.duplicated(keep="last")]

    def _cached_bars(self, ticker: str) -> "pd.DataFrame | None":
        """The ticker's current cache parquet, read as run state.

        It is a merge base (its bars may be published again), so under a
        shadow root it resolves to the shadow's own copy
        (``shadow.interceptor.own_state_reads``) — never a live input the
        same run then overwrites. Outside a shadow root this is a plain read.
        """
        for key in (self._cache_keys(ticker) if self._cache_keys else []):
            df = self._read_cached(key, ticker, own_state=True)
            if df is not None:
                return df
        return None

    def _cached_frames(self, ticker: str) -> Iterator[pd.DataFrame]:
        """Every cache parquet a filled bar may be carried forward from, in order.

        First :meth:`_cached_bars` (the current root's copy under a shadow
        root, the live cache otherwise). Under a shadow root, then the
        ticker's cache parquet in each of the shadow's OWN earlier roots,
        newest first (alpha-engine-config-I11582): on a fresh same-day root the
        current copy does not exist yet, so without them the shadow could
        carry nothing forward once ``staging/daily_closes`` expired, where v1
        carries the bar its earlier run filled. Each frame is tried as a
        separate source, never merged with another, because each root's
        series is on its own adjustment basis (``_rescaled_bar`` measures the
        factor inside one frame). Earlier-root keys are read outside
        ``own_state_reads()`` — they are outside this root, so the
        interceptor reads them live as inputs no shadow run ever writes. v1's
        live cache is never read here. Outside a shadow root this yields the
        live cache alone, exactly as before.
        """
        from collectors.shadow_earlier_roots import earlier_root_days, earlier_root_key
        from shadow.root import active_root

        current = self._cached_bars(ticker)
        if current is not None:
            yield current
        root = active_root()
        if root is None or not self._cache_keys:
            return
        try:
            days = earlier_root_days(root, lookback=SHADOW_ROOT_LOOKBACK_SESSIONS)
        except Exception as exc:  # noqa: BLE001 - a calendar miss leaves the current root only, logged
            logger.warning(
                "price_cache hole fill: could not enumerate earlier shadow roots before %s "
                "(%s) — carry-forward uses the current root's cache only",
                root.trading_day, exc,
            )
            return
        for day in days:
            for key in self._cache_keys(ticker):
                df = self._read_cached(earlier_root_key(key, day), ticker, own_state=False)
                if df is not None:
                    yield df
                    break

    def _scan_actions(self, session: date) -> "frozenset[tuple[str, date]] | None":
        """``(cache ticker, ex-date)`` for every split and cash dividend in
        ``session``'s scan, or None when that scan is absent, unreadable or not
        marked complete. Memoised. A scan covers a rolling window, so it can name
        an action dated before its own session.
        """
        if session not in self._scans:
            key = CORPORATE_ACTION_SCAN_KEY.format(day=session.isoformat())
            actions: "frozenset[tuple[str, date]] | None" = None
            try:
                scan = cast(
                    "dict[str, object]",
                    json.loads(self._s3.get_object(Bucket=self._bucket, Key=key)["Body"].read()),
                )
                if scan.get("complete") is not True:
                    raise ValueError("scan not marked complete")
                found: set[tuple[str, date]] = set()
                for field, date_field in (("splits", "execution_date"), ("dividends_ex", "ex_dividend_date")):
                    for e in cast("list[dict[str, str]]", scan.get(field) or []):
                        found.add((str(e.get("ticker")).replace(".", "-"), date.fromisoformat(str(e.get(date_field)))))
                actions = frozenset(found)
            except Exception as exc:  # noqa: BLE001 - no usable scan: the hole stays refused, recorded by report()
                if _s3_error_code(exc) == "AccessDenied":
                    log = logger.error
                else:
                    log = logger.info if _is_missing(exc) else logger.warning
                    key = f"s3://{self._bucket}/{key}"
                log("price_cache hole fill: corporate-action scan %s unusable (%s)", key, type(exc).__name__)
            self._scans[session] = actions
        return self._scans[session]

    def _side_of_action(self, ticker: str, before: date, hole: date, after: date) -> int | None:
        """0 when every corporate action between the neighbours goes ex after the
        hole (the hole shares the earlier neighbour's basis), 1 when every one
        goes ex on or before it (the later neighbour's basis), else None.

        Evidence must be complete: every session in ``(before, after]`` needs a
        usable scan, or the answer is None and the hole stays refused.
        """
        ex: set[date] = set()
        for s in (d for d in self._sessions if before < d <= after):
            actions = self._scan_actions(s)
            if actions is None:
                return None
            ex |= {d for t, d in actions if t == ticker and before < d <= after}
        if ex and all(e > hole for e in ex):
            return 0
        if ex and all(e <= hole for e in ex):
            return 1
        return None

    # ── fill ─────────────────────────────────────────────────────────────
    def _rescaled_bar(
        self, fetched: pd.DataFrame, source: pd.DataFrame, hole: date, ticker: str,
    ) -> "tuple[dict | None, str]":
        """``source``'s bar for ``hole`` on ``fetched``'s basis, or a refusal reason."""
        h = pd.Timestamp(hole)
        if "Close" not in source.columns or "Close" not in fetched.columns:
            return None, "no Close column"
        if h not in source.index:
            return None, "source has no bar for the session"
        before = fetched.index[fetched.index < h]
        after = fetched.index[fetched.index > h]
        self._volume_refused_k = None
        factors: list[float] = []
        volume_ratios: list[float] = []
        neighbours: list[date] = []
        for ts in (before.max(), after.min()):
            day = pd.Timestamp(ts.date())
            neighbours += [day.date()]  # not .append(): the writer inventory reads that as an ArcticDB write
            if day not in source.index:
                return None, f"source has no bar for neighbour {ts.date()}"
            f_close = float(fetched.at[ts, "Close"])
            s_close = float(source.at[day, "Close"])
            if not (math.isfinite(f_close) and math.isfinite(s_close)) or f_close <= 0 or s_close <= 0:
                return None, f"unusable close on neighbour {ts.date()}"
            factors += [f_close / s_close]
            volume_ratios += [_ratio(fetched, source, cast("object", ts), day, "Volume")]
        if abs(factors[0] / factors[1] - 1.0) <= HOLE_FILL_FACTOR_AGREEMENT:
            k = (factors[0] + factors[1]) / 2.0
            v_scale = _volume_scale(k, volume_ratios)
        else:
            # A split or dividend between the neighbours moves the basis on one
            # side only: the hole takes the factor of the neighbour on its own
            # side of the ex-date (alpha-engine-config-I16662, CBSH 2026-11-30
            # next to its 2026-12-01 5% stock dividend).
            side = self._side_of_action(ticker, neighbours[0], hole, neighbours[1])
            if side is None:
                return None, (
                    f"basis factors disagree around the hole ({factors[0]:.6f} vs "
                    f"{factors[1]:.6f}) — a corporate action adjacent to it"
                )
            k = factors[side]
            v_scale = _volume_scale(k, [volume_ratios[side]])
        bar = source.loc[h]
        close = float(bar.get("Close", float("nan")))
        if not math.isfinite(close) or close <= 0:
            return None, "source close for the session is unusable"
        row: dict = {}
        for col in fetched.columns:
            if col in _PRICE_COLS:
                val = bar.get(col, float("nan"))
                row[col] = float(val) * k if pd.notna(val) else float("nan")
            elif col == "Volume":
                vol = bar.get("Volume", float("nan"))
                if pd.isna(vol):
                    row[col] = float("nan")
                elif v_scale is None:
                    # The neighbours cannot say whether k moved the share count.
                    # Fill the price (dropping the session would trip the
                    # universe row-loss guard) and publish no volume rather than
                    # one off by k; report() names it at ERROR.
                    self._volume_refused_k = k
                    row[col] = float("nan")
                else:
                    vol = float(vol) * v_scale
                    row[col] = int(round(vol)) if pd.api.types.is_integer_dtype(fetched[col]) else vol
            else:
                row[col] = float("nan")
        return row, "ok"

    def fill(self, ticker: str, fetched: pd.DataFrame) -> pd.DataFrame:
        """``fetched`` with every fillable interior-session hole filled."""
        if ticker in self._skip:
            return fetched
        holes = self.holes(fetched.index)
        if not holes:
            return fetched

        rows: dict[pd.Timestamp, dict] = {}
        pending = list(holes)
        reasons: dict[date, str] = {}
        sessions_needed = set(holes)
        for h in holes:
            ts = pd.Timestamp(h)
            before = fetched.index[fetched.index < ts]
            after = fetched.index[fetched.index > ts]
            sessions_needed |= {before.max().date(), after.min().date()}

        # Lazily, and stopping as soon as nothing is pending: a hole the D19
        # file filled costs no cache read, and a hole the current cache filled
        # costs no earlier-root read (``pending`` is read at each resume).
        def _sources() -> Iterator[tuple[str, pd.DataFrame | None]]:
            yield "daily_closes", self._staging_bars(ticker, sorted(sessions_needed))
            if not pending:
                return
            found = False
            for frame in self._cached_frames(ticker):
                found = True
                yield "cache", frame
                if not pending:
                    return
            if not found:
                yield "cache", None

        for name, source in _sources():
            if not pending:
                break
            if source is None:
                for h in pending:
                    reasons.setdefault(h, f"{name}: unavailable")
                continue
            still: list[date] = []
            for h in pending:
                row, why = self._rescaled_bar(fetched, source, h, ticker)
                if row is None:
                    reasons[h] = f"{name}: {why}"
                    still += [h]
                else:
                    rows[pd.Timestamp(h)] = row
                    self.filled.setdefault(ticker, {})[h] = name
                    if self._volume_refused_k is not None:
                        self.volume_refused.setdefault(ticker, {})[h] = self._volume_refused_k
            pending = still

        if pending:
            self.unfilled[ticker] = {h: reasons.get(h, "no source") for h in pending}
        if not rows:
            return fetched
        add = pd.DataFrame.from_dict(rows, orient="index").reindex(columns=fetched.columns)
        add.index.name = fetched.index.name
        return pd.concat([fetched, add]).sort_index()

    def discard(self, ticker: str) -> None:
        """Forget what :meth:`fill` recorded for ``ticker``.

        ``_refresh_stale`` fills BEFORE its write guards so they judge the
        frame it would publish (alpha-engine-config-I11576); a ticker a guard
        then refuses publishes nothing, so its fills must not be reported as
        published — nor its unfilled holes as "published missing".
        """
        self.filled.pop(ticker, None)
        self.unfilled.pop(ticker, None)
        self.volume_refused.pop(ticker, None)

    # ── recording ────────────────────────────────────────────────────────
    def report(self, log: logging.Logger = logger) -> dict:
        """Emit the run's one aggregated record per outcome; return the summary."""
        summary = {
            "tickers_filled": len(self.filled),
            "tickers_unfilled": len(self.unfilled),
        }
        if self.filled:
            by_session = Counter(h.isoformat() for m in self.filled.values() for h in m)
            by_source = Counter(src for m in self.filled.values() for src in m.values())
            log.warning(
                "price_cache hole fill: the vendor answer was missing %d interior NYSE "
                "session bar(s) across %d ticker(s); filled before upload (by session: "
                "%s; by source: %s; sample: %s) — see alpha-engine-config-I11553",
                sum(by_session.values()), len(self.filled), dict(sorted(by_session.items())),
                dict(by_source), sorted(self.filled)[:_SAMPLE],
            )
            summary["filled_by_session"] = dict(by_session)
        if self.unfilled:
            by_session = Counter(h.isoformat() for m in self.unfilled.values() for h in m)
            by_reason = Counter(r for m in self.unfilled.values() for r in m.values())
            recent = any(h >= self._alert_from for m in self.unfilled.values() for h in m)
            (log.error if recent else log.warning)(
                "price_cache hole fill: %d interior NYSE session bar(s) across %d "
                "ticker(s) could NOT be filled and are published missing (by session: "
                "%s; by reason: %s; sample: %s)%s — see alpha-engine-config-I11553",
                sum(by_session.values()), len(self.unfilled), dict(sorted(by_session.items())),
                dict(by_reason), sorted(self.unfilled)[:_SAMPLE],
                "" if recent else " [all older than the D19 staging retention: long-standing gaps]",
            )
            summary["unfilled_by_session"] = dict(by_session)
        if self.volume_refused:
            refused = {
                t: {h.isoformat(): round(k, 6) for h, k in m.items()}
                for t, m in sorted(self.volume_refused.items())
            }
            log.error(
                "price_cache hole fill: %d filled bar(s) across %d ticker(s) were published "
                "with NO volume, because the neighbours' volumes could not say whether the "
                "basis factor k is a share-count change (split or stock dividend) or a cash "
                "dividend; guessing compounds the volume on every refresh. {ticker: "
                "{session: k}}: %s — see collectors/price_cache_holes.py::_volume_scale",
                sum(len(m) for m in refused.values()), len(refused),
                dict(list(refused.items())[:_SAMPLE]),
            )
            summary["volume_refused"] = sum(len(m) for m in refused.values())
        return summary
