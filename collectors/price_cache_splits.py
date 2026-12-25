"""Split restatement for the price-cache refresh, whatever the size of the jump.

``collectors/prices.py::_refresh_stale`` replaces each ticker's
``reference/price_cache/{T}.parquet`` with a fresh 10-year vendor answer
(``auto_adjust=True``) and trusted the vendor to have folded every split into
it. The vendor does not always: CBSH's 5% stock dividend (polygon ``1:1.05``,
ex 2026-12-01) was still missing from every refresh three weeks later, so the
cache held the pre-ex closes on the old basis. Nothing downstream repaired it:

* the split guard (``prices._split_guard``) only chooses which tickers to
  re-fetch, and it skips any factor within ``corporate_actions.
  _ORIENTATION_MIN_SEPARATION`` of 1, because a 5% boundary move cannot be told
  from an ordinary day on the series alone;
* the weekly ArcticDB rebuild restates a split only while the registry says it
  was never applied to the universe, and the daily path had already marked
  CBSH applied on 12-01, so the rebuild would write the cache's basis as is;
* the jump audit screens moves over 18%, so a ~7% boundary passes.

:class:`SplitRestater` makes the cache carry every split the polygon split scan
reports. For each split in the scan window whose ex-date the frame spans it
decides whether the vendor answer already reflects it, and restates the frame
(``corporate_actions.restate_series_for_splits``) only when it does not. The
decision never trusts the frame's own history, so a restated or vendor-adjusted
series is never adjusted twice:

* **Factor far from 1** (a 2:1 split and larger): the boundary move itself is
  decisive (``corporate_actions.price_evidence_orientation``). A boundary that
  prints the factor means the vendor has not adjusted; no such boundary means
  it has.
* **Factor near 1** (stock dividends, spin-off style records): the frame's
  closes on the last session before the ex-date and the first on or after it
  are each compared with polygon's UNADJUSTED close for the same session,
  the two-neighbour basis comparison of ``price_cache_holes`` (nousergon-data
  #2654). The ratio of the two basis factors is the split factor when the
  vendor reflects the split and 1 when it does not. Cash dividends move both
  neighbours alike, so they cancel.

A share split or stock dividend divides pre-ex volume by the factor. A spin-off
or other distribution the scan reports as a split (``1000:1061``, ``100:239``;
``corporate_actions.share_split.is_share_split`` tells them apart, inside
``restate_series_for_splits``) restates
price only, because it changes no share count.

Anything the evidence cannot settle (the reference cannot be read, or the
ratio sits near neither answer) is left as the vendor sent it and reported at
ERROR, never guessed. The weekly rebuild asks the same :meth:`SplitRestater.verdict`
of the stored cache and restates what it lacks (``features.compute.
_settle_cache_splits``), so an unsettled split is never frozen behind the
write-once marker.
"""

from __future__ import annotations

import logging
import math
from collections.abc import Callable
from datetime import date, timedelta

from typing import cast

import pandas as pd  # pyright: ignore[reportMissingTypeStubs] - pandas ships no typing metadata

from corporate_actions import (
    _ORIENTATION_MIN_SEPARATION,  # pyright: ignore[reportPrivateUsage] - the one shared near-1 boundary
    CorporateAction,
    expected_factor,
    price_evidence_orientation,
)
from corporate_actions._split_math import (
    restate_series_for_splits,  # pyright: ignore[reportUnknownVariableType] - untyped event dicts
)

logger = logging.getLogger(__name__)

#: Days of split history every refresh is checked against. The vendor re-sends
#: the whole 10-year history on each refresh, so a split it never adjusted for
#: reappears unadjusted on every refresh. The window covers a full year, so an
#: annual stock dividend (CBSH pays one each December) is checked again next year.
SPLIT_RESTATE_LOOKBACK_DAYS = 400

#: Calendar days of polygon unadjusted bars read on each side of an ex-date:
#: enough to find the session before it and the one on or after it across a
#: holiday weekend.
_REFERENCE_PAD_DAYS = 10

#: Share of the log distance between "reflected" and "not reflected" (``|ln
#: factor|``) a measured basis ratio may sit from either answer. A third leaves
#: the middle third undecided: 1.6% either side for a 5% stock dividend, wider
#: than a quarterly cash dividend landing on the ex-date.
_VERDICT_TOLERANCE_SHARE = 1.0 / 3.0

REFLECTED = "reflected"
UNREFLECTED = "unreflected"
UNKNOWN = "unknown"
NOT_SPANNED = "not_spanned"

ReferenceBars = Callable[[str, str, str], pd.DataFrame]
_SAMPLE = 20


def _polygon_unadjusted_bars(ticker: str, start: str, end: str) -> pd.DataFrame:
    from polygon_client import polygon_client

    return polygon_client().get_daily_bars(ticker, start, end, adjusted=False)


def _cache_ticker(polygon_ticker: str) -> str:
    """Polygon class-share tickers use ``.`` (``BRK.B``); the cache uses ``-``."""
    return str(polygon_ticker).replace(".", "-")


def _closes(frame: pd.DataFrame) -> dict[date, float]:
    """``{session: close}`` for every positive, finite close in ``frame``."""
    stamps = cast("list[pd.Timestamp]", list(pd.DatetimeIndex(frame.index)))
    values = cast("list[float]", frame["Close"].astype("float64").tolist())  # pyright: ignore[reportUnknownMemberType] - pandas column is untyped
    out: dict[date, float] = {}
    for ts, value in zip(stamps, values):
        if math.isfinite(value) and value > 0:
            out[date(ts.year, ts.month, ts.day)] = value
    return out


def _as_series(closes: dict[date, float]) -> pd.Series:
    days = sorted(closes)
    return pd.Series([closes[d] for d in days], index=pd.DatetimeIndex(days), dtype="float64")


def is_near_one(factor: float) -> bool:
    """True when ``factor`` cannot be told from an ordinary day's move on the
    series alone (the shared ``_ORIENTATION_MIN_SEPARATION`` boundary)."""
    return 1.0 / _ORIENTATION_MIN_SEPARATION < factor < _ORIENTATION_MIN_SEPARATION


def is_near_one_action(action: CorporateAction) -> bool:
    """:func:`is_near_one` for ``action``'s factor; False for a malformed ratio."""
    try:
        return is_near_one(expected_factor(action))
    except Exception:  # noqa: BLE001 - malformed ratio: nothing to test
        return False


def one_split_per_ex_date(
    actions: "list[CorporateAction]",
) -> "tuple[list[CorporateAction], dict[str, dict[str, str]]]":
    """``actions`` with one split per (ticker, ex-date), and the refused ones as
    ``{ticker: {ex_date: why}}``.

    An exact duplicate row would add the same event twice and compound the
    factor; two different ratios on one ex-date cannot both be right, so neither
    is kept. Actions of any other type pass through unchanged.
    """
    kept: list[CorporateAction] = []
    by_key: dict[tuple[str, str], dict[str, CorporateAction]] = {}
    for action in actions:
        if getattr(action, "type", "split") != "split":
            kept += [action]
            continue
        key = (_cache_ticker(action.ticker), str(action.ex_date)[:10])
        by_key.setdefault(key, {})[action.action_id] = action
    conflicts: dict[str, dict[str, str]] = {}
    for (ticker, ex), variants in sorted(by_key.items()):
        if len(variants) > 1:
            ratios = sorted(f"{a.split_from}:{a.split_to}" for a in variants.values())
            conflicts.setdefault(ticker, {})[ex] = f"conflicting split ratios {ratios}"
            continue
        kept += [next(iter(variants.values()))]
    return kept, conflicts


class SplitRestater:
    """Restate refreshed price-cache frames for every split the scan reports.

    ``scan()`` returns the polygon split scan over
    :data:`SPLIT_RESTATE_LOOKBACK_DAYS` as ``CorporateAction``s and RAISES when
    it cannot look. It runs at most once, on first use, and serves the split
    guard too (:meth:`within`), so one run makes one scan. When it fails nothing
    can be checked, and :meth:`report` says so at ERROR.
    ``reference_bars(polygon_ticker, start, end)`` returns unadjusted daily
    bars with a ``Close`` column; it defaults to polygon and is read only for
    near-1 factors, once per action per run.
    """

    def __init__(
        self,
        scan: "Callable[[], list[CorporateAction]]",
        *,
        reference_bars: "ReferenceBars | None" = None,
    ) -> None:
        self._scan = scan
        self._loaded = False
        self._scan_error = ""
        self._actions: list[CorporateAction] = []
        self._by_ticker: dict[str, list[CorporateAction]] = {}
        self._reference_bars = reference_bars or _polygon_unadjusted_bars
        self._reference: dict[str, "dict[date, float] | str"] = {}
        self.restated: dict[str, list[str]] = {}
        self.unverified: dict[str, dict[str, str]] = {}
        self.checked = 0
        # Whole-market, so reported only for a ticker this run refreshes.
        self._conflicts: dict[str, dict[str, str]] = {}

    def _load(self) -> None:
        if self._loaded:
            return
        self._loaded = True
        try:
            actions = list(self._scan() or [])
        except Exception as exc:  # noqa: BLE001 - "could not look" is recorded, never read as "no splits"
            # The type only: a polygon error's text carries the request URL and its apiKey.
            self._scan_error = type(exc).__name__
            return
        splits = [a for a in actions if getattr(a, "type", "split") == "split"]
        self._actions, self._conflicts = one_split_per_ex_date(splits)
        for action in self._actions:
            self._by_ticker.setdefault(_cache_ticker(action.ticker), []).extend([action])

    def within(self, start: str, end: str) -> list[CorporateAction]:
        """The scan's splits with an ex-date in ``[start, end]``; raises when the scan failed."""
        self._load()
        if self._scan_error:
            raise RuntimeError(f"polygon split scan failed ({self._scan_error})")
        return [a for a in self._actions if start <= str(a.ex_date)[:10] <= end]

    def actions_for(self, ticker: str) -> list[CorporateAction]:
        self._load()
        return self._by_ticker.get(ticker, [])

    # ── evidence ─────────────────────────────────────────────────────────
    def _reference_close(self, action: CorporateAction) -> "dict[date, float] | str":
        """Polygon's unadjusted closes around ``action``'s ex-date, or why not."""
        if action.action_id in self._reference:
            return self._reference[action.action_id]
        ex = date.fromisoformat(str(action.ex_date)[:10])
        start = (ex - timedelta(days=_REFERENCE_PAD_DAYS)).isoformat()
        end = (ex + timedelta(days=_REFERENCE_PAD_DAYS)).isoformat()
        result: "dict[date, float] | str"
        try:
            bars = self._reference_bars(str(action.ticker), start, end)
            result = _closes(bars) if "Close" in bars.columns else "reference has no Close"
        except Exception as exc:  # noqa: BLE001 - an unreadable reference is an unknown verdict, reported
            # The type only: a polygon error's text carries the request URL and its apiKey.
            result = f"unadjusted reference unavailable ({type(exc).__name__})"
        self._reference[action.action_id] = result
        return result

    def verdict(self, ticker: str, frame: pd.DataFrame, action: CorporateAction) -> tuple[str, str]:
        """Does ``frame`` already carry ``action``? ``(verdict, reason)``."""
        ex = date.fromisoformat(str(action.ex_date)[:10])
        label = f"split {action.split_from}:{action.split_to} ex {ex.isoformat()}"
        if "Close" not in frame.columns:
            return UNKNOWN, f"{label}: frame has no Close column"
        close = _closes(frame)
        before = [d for d in close if d < ex]
        after = [d for d in close if d >= ex]
        if not before or not after:
            return NOT_SPANNED, f"{label}: frame does not span the ex-date"
        try:
            factor = expected_factor(action)
        except Exception as exc:  # noqa: BLE001 - malformed ratio: nothing to restate by
            return UNKNOWN, f"{label}: no usable factor ({type(exc).__name__})"
        if factor <= 0 or abs(math.log(factor)) < 1e-9:
            return REFLECTED, f"{label}: factor is 1"

        if not is_near_one(factor):
            orientation = price_evidence_orientation(_as_series(close), action)
            if orientation == "direct":
                return UNREFLECTED, f"{label}: the boundary still moves by the split factor"
            if orientation == "none":
                return REFLECTED, f"{label}: no boundary moves by the split factor"
            return UNKNOWN, f"{label}: boundary evidence is {orientation}"

        reference = self._reference_close(action)
        if isinstance(reference, str):
            return UNKNOWN, f"{label}: {reference}"
        pre, post = max(before), min(after)
        if pre not in reference or post not in reference:
            return UNKNOWN, f"{label}: the reference lacks a neighbouring session"
        ratio = (close[pre] / reference[pre]) / (close[post] / reference[post])
        tolerance = _VERDICT_TOLERANCE_SHARE * abs(math.log(factor))
        measured = (
            f"basis ratio {ratio:.4f} on {pre.isoformat()}/{post.isoformat()} "
            f"vs factor {factor:.4f}"
        )
        if abs(math.log(ratio) - math.log(factor)) <= tolerance:
            return REFLECTED, f"{label}: {measured}"
        if abs(math.log(ratio)) <= tolerance:
            # The frame is on the unadjusted basis. Before history is rewritten,
            # the market itself must have moved by the factor: a false record
            # (a 1:1.4 or 5:4 on a flat series) shows no such move. Below about
            # 15% the check cannot reject anything, because an ordinary day
            # lands inside the same tolerance.
            moved = price_evidence_orientation(_as_series(reference), action)
            if moved != "direct":
                return UNKNOWN, f"{label}: {measured}, but no price move by the factor ({moved})"
            return UNREFLECTED, f"{label}: {measured}"
        return UNKNOWN, f"{label}: {measured} sits near neither answer"

    # ── restatement ──────────────────────────────────────────────────────
    def restate(self, ticker: str, frame: pd.DataFrame) -> pd.DataFrame:
        """``frame`` with every split it does not yet carry folded in."""
        self._load()
        for ex, why in self._conflicts.get(ticker, {}).items():
            self.unverified.setdefault(ticker, {})[ex] = why
        restated, _states = self.restate_actions(ticker, frame, self.actions_for(ticker))
        return restated

    def restate_actions(
        self, ticker: str, frame: pd.DataFrame, actions: list[CorporateAction],
    ) -> tuple[pd.DataFrame, dict[str, tuple[str, str]]]:
        """``frame`` with each of ``actions`` it does not yet carry folded in,
        and ``{action_id: (verdict, reason)}`` as judged on ``frame``.

        A split judged :data:`UNREFLECTED` is restated, so the returned frame
        carries it; any other verdict leaves the frame as it was for it.
        """
        events: list[dict[str, object]] = []
        states: dict[str, tuple[str, str]] = {}
        for action in sorted(actions, key=lambda a: str(a.ex_date)):
            state, reason = self.verdict(ticker, frame, action)
            states[action.action_id] = (state, reason)
            if state == NOT_SPANNED:
                continue
            self.checked += 1
            if state == UNREFLECTED:
                # Not .append(): the writer inventory reads that as an ArcticDB write.
                event: dict[str, object] = {
                    "execution_date": action.ex_date,
                    "split_from": action.split_from,
                    "split_to": action.split_to,
                }
                events += [event]
                self.restated.setdefault(ticker, []).extend([str(action.ex_date)])
            elif state == UNKNOWN:
                self.unverified.setdefault(ticker, {})[str(action.ex_date)] = reason
        if not events:
            return frame, states
        # Volume moves only for a share split or stock dividend; a spin-off
        # record restates price alone (``restate_series_for_splits``).
        restated = restate_series_for_splits(frame, events)
        if "Volume" in frame.columns and restated is not frame:
            # Keep the vendor's volume dtype (an integer column stays integer).
            restated["Volume"] = restated["Volume"].astype(frame["Volume"].dtype)  # pyright: ignore[reportUnknownMemberType] - pandas column is untyped
        return restated, states

    # ── recording ────────────────────────────────────────────────────────
    def report(self, log: logging.Logger = logger) -> dict[str, int]:
        """One aggregated record per outcome; returns the run summary."""
        if not self._loaded:
            return {}
        summary: dict[str, int] = {
            "split_scan_failed": int(bool(self._scan_error)),
            "splits_checked": self.checked,
            "splits_restated": sum(len(v) for v in self.restated.values()),
            "splits_unverified": sum(len(v) for v in self.unverified.values()),
        }
        if self._scan_error:
            log.error(
                "price_cache split restatement: the polygon split scan failed (%s), so no "
                "refreshed frame was checked for a split the vendor left unadjusted",
                self._scan_error,
            )
        if self.restated:
            log.warning(
                "price_cache split restatement: the vendor answer lacked %d split(s) across "
                "%d ticker(s); restated before upload: %s",
                summary["splits_restated"], len(self.restated),
                dict(list(sorted(self.restated.items()))[:_SAMPLE]),
            )
        if self.unverified:
            log.error(
                "price_cache split restatement: %d split(s) across %d ticker(s) could not be "
                "verified and were uploaded as the vendor sent them: %s",
                summary["splits_unverified"], len(self.unverified),
                dict(list(sorted(self.unverified.items()))[:_SAMPLE]),
            )
        return summary
