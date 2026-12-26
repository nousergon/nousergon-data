"""Every split or stock dividend the polygon scan reports reaches the price
cache, whatever the size of its boundary move (collectors/price_cache_splits.py).

Measured 2026-12-25 (read-only): CBSH's 5% stock dividend (polygon ``1:1.05``,
ex 2026-12-01) was missing from every vendor refresh, so the cache held 11-27
54.16 and 11-30 53.73 where the adjusted closes are 51.58 and 51.17. The move
on the ex-date (~ -7%) is below the jump audit's screen, the split guard skips
near-1 factors, and the rebuild's restatement was already marked applied, so
nothing restated it. The prices here are synthetic, shaped like that case.
"""

from __future__ import annotations

import io
import logging
from datetime import date, datetime, timezone

import pandas as pd
import pytest

from collectors import prices
from collectors.price_cache_splits import (
    REFLECTED,
    UNREFLECTED,
    SplitRestater,
)
from corporate_actions import CorporateAction

EX = "2026-12-01"
STOCK_DIVIDEND = CorporateAction.from_split("CBSH", EX, 1, 1.05)

# Unadjusted market closes around the ex-date (what polygon adjusted=false serves).
RAW = {
    "2026-11-24": 53.69, "2026-11-25": 54.02, "2026-11-26": 54.10, "2026-11-27": 54.16,
    "2026-11-30": 53.73, "2026-12-01": 49.92, "2026-12-02": 49.35, "2026-12-03": 48.48,
}


def _vendor_frame(*, adjusted: bool) -> pd.DataFrame:
    idx = pd.DatetimeIndex(list(RAW))
    close = pd.Series(list(RAW.values()), index=idx)
    if adjusted:
        close[close.index < pd.Timestamp(EX)] /= 1.05
    return pd.DataFrame(
        {"Open": close, "High": close, "Low": close, "Close": close, "Volume": 1_050_000},
        index=idx,
    )


def _raw_reference(calls: list[str] | None = None):
    def bars(ticker: str, start: str, end: str) -> pd.DataFrame:
        if calls is not None:
            calls.append(ticker)
        idx = pd.DatetimeIndex(list(RAW))
        return pd.DataFrame({"Close": list(RAW.values())}, index=idx)
    return bars


def _restater(*actions: CorporateAction, reference=None) -> SplitRestater:
    return SplitRestater(lambda: list(actions), reference_bars=reference or _raw_reference())


def test_small_stock_dividend_is_restated():
    from features.compute import _ACTION_JUMP_SCREEN_THRESHOLD

    vendor = _vendor_frame(adjusted=False)
    move = vendor.loc[EX, "Close"] / vendor.loc["2026-11-30", "Close"] - 1
    assert abs(move) < _ACTION_JUMP_SCREEN_THRESHOLD  # the jump audit never sees it

    restater = _restater(STOCK_DIVIDEND)
    out = restater.restate("CBSH", vendor)

    assert out.loc["2026-11-30", "Close"] == pytest.approx(53.73 / 1.05)
    assert out.loc["2026-11-27", "Close"] == pytest.approx(54.16 / 1.05)
    assert out.loc[EX, "Close"] == 49.92  # the ex-date and after are the market's own
    assert out.loc["2026-11-30", "Volume"] == round(1_050_000 * 1.05)
    assert out["Volume"].dtype == vendor["Volume"].dtype
    assert restater.restated == {"CBSH": [EX]}
    assert restater.report()["splits_restated"] == 1


def test_already_adjusted_series_is_not_double_adjusted():
    vendor = _vendor_frame(adjusted=True)
    restater = _restater(STOCK_DIVIDEND)

    assert restater.verdict("CBSH", vendor, STOCK_DIVIDEND)[0] == REFLECTED
    out = restater.restate("CBSH", vendor)
    pd.testing.assert_frame_equal(out, vendor)
    assert restater.restated == {}

    # Restating our own output is a no-op too: the evidence is the market's
    # unadjusted closes, never the series' own history.
    once = _restater(STOCK_DIVIDEND).restate("CBSH", _vendor_frame(adjusted=False))
    pd.testing.assert_frame_equal(_restater(STOCK_DIVIDEND).restate("CBSH", once), once)


def test_unverifiable_stock_dividend_is_uploaded_as_sent_and_reported(caplog):
    def down(ticker: str, start: str, end: str) -> pd.DataFrame:
        raise ConnectionError("polygon down ?apiKey=SECRET")

    vendor = _vendor_frame(adjusted=False)
    restater = _restater(STOCK_DIVIDEND, reference=down)
    with caplog.at_level(logging.ERROR):
        out = restater.restate("CBSH", vendor)
        summary = restater.report()
    pd.testing.assert_frame_equal(out, vendor)
    assert summary["splits_unverified"] == 1
    assert "could not be verified" in caplog.text
    assert "SECRET" not in caplog.text


def test_large_split_the_vendor_missed_is_restated_from_the_boundary_alone():
    split = CorporateAction.from_split("NVDA", "2026-09-22", 1, 4)
    idx = pd.bdate_range(end="2026-10-02", periods=20)
    closes = [400.0 + i for i in range(20)]
    frame = pd.DataFrame({"Close": closes}, index=idx)
    frame.loc[frame.index >= pd.Timestamp("2026-09-22"), "Close"] /= 4
    calls: list[str] = []
    restater = _restater(split, reference=_raw_reference(calls))

    out = restater.restate("NVDA", frame)
    assert out.loc["2026-09-21", "Close"] == pytest.approx(frame.loc["2026-09-21", "Close"] / 4)
    assert calls == []  # a 4:1 boundary settles itself; no polygon call
    assert restater.restate("NVDA", out).equals(out)


def test_split_scan_failure_is_reported_never_read_as_no_splits(caplog):
    def broken() -> list:
        raise ConnectionError("polygon down")

    restater = SplitRestater(broken, reference_bars=_raw_reference())
    vendor = _vendor_frame(adjusted=False)
    with caplog.at_level(logging.ERROR):
        assert restater.restate("CBSH", vendor) is vendor
        assert restater.report()["split_scan_failed"] == 1
    assert "split scan failed" in caplog.text
    with pytest.raises(RuntimeError):
        restater.within("2026-11-01", "2026-12-26")


class _FakeS3:
    def __init__(self, frame: pd.DataFrame) -> None:
        self._frame = frame

    def get_object(self, Bucket: str, Key: str) -> dict:
        buf = io.BytesIO()
        self._frame.to_parquet(buf)
        return {"Body": io.BytesIO(buf.getvalue())}


def test_fresh_parquet_missing_a_stock_dividend_is_refetched():
    """The split guard re-fetches a fresh parquet whose near-1 split it can now verify."""
    written = datetime(2026, 12, 3, 22, 0, tzinfo=timezone.utc)
    fresh = {"CBSH": ("reference/price_cache/CBSH.parquet", written)}
    restater = _restater(STOCK_DIVIDEND)

    forced = prices._split_guard(
        _FakeS3(_vendor_frame(adjusted=False)), "b", fresh, pd.Timestamp("2026-12-04").date(),
        split_scan=restater.within, split_restater=restater,
    )
    assert "does not carry it" in forced["CBSH"]

    assert prices._split_guard(
        _FakeS3(_vendor_frame(adjusted=True)), "b", fresh, pd.Timestamp("2026-12-04").date(),
        split_scan=restater.within, split_restater=restater,
    ) == {}
    assert restater.verdict("CBSH", _vendor_frame(adjusted=False), STOCK_DIVIDEND)[0] == UNREFLECTED


class _Registry:
    def __init__(self) -> None:
        self.marked: list[tuple[str, str]] = []

    def list_actions(self, types: list[str]) -> list:
        return [STOCK_DIVIDEND]

    def is_applied(self, store: str, action_id: str) -> bool:
        return False

    def record_detected(self, action: CorporateAction, run_id: str) -> None:
        pass

    def mark_applied(self, action: CorporateAction, store: str, run_id: str | None = None) -> None:
        self.marked += [(action.action_id, store)]


def test_rebuild_carries_the_restated_cache_without_restating_it_again(monkeypatch):
    """The weekly ArcticDB rebuild (override_base=False) writes the cache's basis."""
    from features import compute as _c

    cache = _vendor_frame(adjusted=True)
    pin = cache.iloc[:3].copy()  # a stale cache that pins the delta window before the ex-date
    monkeypatch.setattr(_c, "_detect_split_actions", lambda *a, **k: {"CBSH": [STOCK_DIVIDEND]})
    delta = pd.DataFrame(
        {"Open": [48.9], "High": [48.9], "Low": [48.9], "Close": [48.9], "Volume": [1.0]},
        index=pd.Index(["CBSH"], name="ticker"),
    )
    monkeypatch.setattr(
        _c, "_load_delta_from_daily_closes",
        lambda *a, **k: {"CBSH": [{"date": pd.Timestamp("2026-12-04"), **delta.loc["CBSH"].to_dict()}]},
    )

    monkeypatch.setattr(_c, "_cache_split_checker", lambda: _restater(), raising=False)
    registry = _Registry()
    out, split_tickers = _c._apply_daily_delta(
        None, "b", "2026-12-04", {"CBSH": cache.copy(), "PIN": pin},
        registry=registry, override_base=False,  # pyright: ignore[reportArgumentType] - minimal registry fake
    )
    cbsh = out["CBSH"]["Close"]
    assert cbsh.loc["2026-11-30"] == pytest.approx(53.73 / 1.05)
    assert cbsh.loc["2026-12-04"] == 48.9
    assert "CBSH" not in split_tickers
    # Marked applied to the universe, so the daily path cannot restate the
    # rewritten series again (its near-1 evidence gate cannot tell).
    assert registry.marked == [(STOCK_DIVIDEND.action_id, _c._RESTATE_STORE)]


def _rebuild(
    monkeypatch, cache: pd.DataFrame, action: CorporateAction, *, reference=None, delta=True,
    marked_before: bool = False,
):
    """One weekly-rebuild pass (override_base=False) over ``cache`` for ``action``."""
    from features import compute as _c

    ticker = action.ticker
    pin = cache.iloc[:3].copy()  # a stale cache that pins the delta window before the ex-date
    monkeypatch.setattr(_c, "_detect_split_actions", lambda *a, **k: {ticker: [action]})
    monkeypatch.setattr(_c, "_cache_split_checker", lambda: _restater(reference=reference), raising=False)
    bar = {"Open": 1.0, "High": 1.0, "Low": 1.0, "Close": 1.0, "Volume": 1.0}
    day = cache.index.max() + pd.Timedelta(days=1)
    rows = {"PIN": [{"date": day, **bar}]}
    if delta:
        rows[ticker] = [{"date": day, **bar}]
    monkeypatch.setattr(_c, "_load_delta_from_daily_closes", lambda *a, **k: rows)

    class _Marks(_Registry):
        def list_actions(self, types: list[str]) -> list:
            return [action]

        def is_applied(self, store: str, action_id: str) -> bool:
            return (action_id, store) in self.marked

    registry = _Marks()
    if marked_before:
        registry.marked += [(action.action_id, _c._RESTATE_STORE)]
    out, _ = _c._apply_daily_delta(
        None, "b", day.strftime("%Y-%m-%d"), {ticker: cache.copy(), "PIN": pin},
        registry=registry, override_base=False,  # pyright: ignore[reportArgumentType] - minimal registry fake
    )
    return out[ticker], registry.marked


def test_rebuild_never_marks_a_near_one_split_the_cache_restater_could_not_verify(monkeypatch, caplog):
    """The refresh uploads an unverifiable split as the vendor sent it. Marking
    it applied would freeze the unadjusted history behind a write-once marker."""

    def down(ticker: str, start: str, end: str) -> pd.DataFrame:
        raise ConnectionError("polygon down")

    cache = _vendor_frame(adjusted=False)
    with caplog.at_level(logging.ERROR):
        out, marked = _rebuild(monkeypatch, cache, STOCK_DIVIDEND, reference=down)
    assert marked == []
    assert "could not be verified" in caplog.text
    # Pending, not guessed: ca.apply cannot tell a 5% boundary from an ordinary day.
    assert out.loc["2026-11-30", "Close"] == 53.73


def test_rebuild_restates_an_inverted_record_the_cache_restater_left_unadjusted(monkeypatch):
    """A far-from-1 record the boundary contradicts (inverse) is UNKNOWN to the
    refresh; ``ca.apply`` must still get it, apply the market-corrected factor,
    and only then mark it."""
    from features import compute as _c

    inverted = CorporateAction.from_split("NVDA", "2026-09-22", 4, 1)  # market shows a 1:4
    idx = pd.bdate_range(end="2026-10-02", periods=20)
    cache = pd.DataFrame({"Close": [400.0 + i for i in range(20)], "Volume": 1_000.0}, index=idx)
    cache.loc[cache.index >= pd.Timestamp("2026-09-22"), "Close"] /= 4
    out, marked = _rebuild(monkeypatch, cache, inverted)
    assert out.loc["2026-09-21", "Close"] == pytest.approx(cache.loc["2026-09-21", "Close"] / 4)
    assert marked == [(inverted.action_id, _c._RESTATE_STORE)]


def test_rebuild_marks_a_carried_split_for_a_ticker_with_no_delta_rows(monkeypatch):
    """A restated cache with no delta rows this week still gets its marker, so a
    later ca.apply cannot restate the near-1 split a second time."""
    from features import compute as _c

    out, marked = _rebuild(monkeypatch, _vendor_frame(adjusted=True), STOCK_DIVIDEND, delta=False)
    assert marked == [(STOCK_DIVIDEND.action_id, _c._RESTATE_STORE)]
    assert out.loc["2026-11-30", "Close"] == pytest.approx(53.73 / 1.05)


def test_rebuild_restates_a_cache_split_whose_marker_already_exists(monkeypatch, caplog):
    """CBSH: the daily path marked the split applied on 12-01 while the cache
    stayed on the old basis. The universe is rewritten from the cache, so the
    marker must not stop the rebuild from restating it."""
    with caplog.at_level(logging.WARNING):
        out, _ = _rebuild(monkeypatch, _vendor_frame(adjusted=False), STOCK_DIVIDEND, marked_before=True)
    assert out.loc["2026-11-30", "Close"] == pytest.approx(53.73 / 1.05)
    assert any(r.levelno >= logging.WARNING and "lacked" in r.getMessage() for r in caplog.records)


def test_rebuild_error_names_the_marker_state_it_left(monkeypatch, caplog):
    """An unsettled split with a marker already present must not be reported as left unmarked."""

    def down(ticker: str, start: str, end: str) -> pd.DataFrame:
        raise ConnectionError("polygon down")

    with caplog.at_level(logging.ERROR):
        _rebuild(monkeypatch, _vendor_frame(adjusted=False), STOCK_DIVIDEND,
                 reference=down, marked_before=True)
    assert "left unmarked" not in caplog.text
    assert "'present'" in caplog.text


def test_weekly_rebuild_ca_apply_never_scales_volume_for_a_spinoff_record():
    """A 100:239 record past the cache end goes to ca.apply; a spin-off changes no share count."""
    import corporate_actions as ca

    spinoff = CorporateAction.from_split("XYZ", "2026-09-22", 100, 239)
    idx = pd.bdate_range(end="2026-10-02", periods=20)
    frame = pd.DataFrame({"Close": [100.0] * 20, "Volume": 1_000_000.0}, index=idx)
    frame.loc[frame.index >= pd.Timestamp("2026-09-22"), "Close"] *= 100 / 239
    out, results = ca.apply(frame, [spinoff], store=ca.STORE_ARCTICDB_UNIVERSE, registry=None)
    assert results[0]["status"] == "applied"
    assert out.loc["2026-09-21", "Close"] == pytest.approx(100 * 100 / 239)
    assert (out["Volume"] == 1_000_000).all()


@pytest.mark.parametrize("ratio", [(1, 1.4), (5, 4)])
def test_false_near_one_record_on_a_flat_series_never_rewrites_history(ratio: tuple[float, float]):
    """A 20-45% factor shows in prices; with no such move the record is not restated."""
    bogus = CorporateAction.from_split("FLAT", EX, *ratio)
    idx = pd.DatetimeIndex(list(RAW))
    frame = pd.DataFrame({"Close": 100.0, "Volume": 1_000}, index=idx)

    def reference(ticker: str, start: str, end: str) -> pd.DataFrame:
        return pd.DataFrame({"Close": 100.0}, index=idx)

    restater = _restater(bogus, reference=reference)
    pd.testing.assert_frame_equal(restater.restate("FLAT", frame), frame)
    assert "no price move" in restater.unverified["FLAT"][EX]


@pytest.mark.parametrize("ratio", [(50, 51), (100, 103)])
def test_two_and_three_percent_stock_dividends_scale_volume(ratio: tuple[int, int]):
    """A 2% or 3% stock dividend is a share-count change, not a distribution."""
    from corporate_actions.share_split import is_share_split

    assert is_share_split(*ratio)
    assert not is_share_split(1000, 1061)


@pytest.mark.parametrize("split_from", [30, 50, 100])
def test_reverse_split_larger_than_one_for_25_still_scales_volume(split_from: int):
    """A reverse 1-for-30 (30:1) is a share-count change; volume shrinks by 30."""
    from corporate_actions import restate_series_for_splits
    from corporate_actions.share_split import is_share_split

    assert is_share_split(split_from, 1)
    idx = pd.bdate_range(end="2026-10-02", periods=10)
    frame = pd.DataFrame({"Close": 1.0, "Volume": 3_000_000.0}, index=idx)
    ex = idx[5].strftime("%Y-%m-%d")
    out = restate_series_for_splits(frame, [{"execution_date": ex, "split_from": split_from, "split_to": 1}])
    assert out.loc[idx[0], "Volume"] == 3_000_000 / split_from
    assert out.loc[idx[0], "Close"] == split_from


def test_backfill_writes_universe_markers_only_after_the_write(monkeypatch):
    """A rebuild that stops before its ArcticDB write must leave no marker, or
    the rerun skips the restatement and writes the old basis (write-then-mark)."""
    import inspect

    import corporate_actions as ca
    from builders import backfill
    from features import compute as _c

    written: list[tuple[str, str]] = []
    monkeypatch.setattr(
        ca.CorporateActionRegistry, "mark_applied",
        lambda self, action, store, *, run_id=None: written.append((action.action_id, store)) or True,
    )
    registry = _c._build_registry(object(), "b", defer_universe_marks=True)
    assert registry is not None
    registry.mark_applied(STOCK_DIVIDEND, _c._RESTATE_STORE, run_id="r")
    assert written == []
    assert registry.is_applied(_c._RESTATE_STORE, STOCK_DIVIDEND.action_id)
    assert isinstance(registry, _c.DeferredMarks)
    assert registry.flush("CBSH") == 1
    assert written == [(STOCK_DIVIDEND.action_id, _c._RESTATE_STORE)]

    src = inspect.getsource(backfill.backfill)
    assert "defer_universe_marks=True" in src
    write = src.index("universe_lib.write(ticker, to_arctic_canonical(symbol_df))")
    assert src.index("registry.flush(ticker)") > write


@pytest.mark.parametrize("ratio", [(100, 239), (1000, 1061)])
def test_spinoff_record_restates_price_but_never_volume(ratio: tuple[int, int]):
    """Polygon reports spin-offs as split records; a spin-off changes no share count."""
    split_from, split_to = ratio
    spinoff = CorporateAction.from_split("CBSH", EX, split_from, split_to)
    factor = split_from / split_to
    idx = pd.DatetimeIndex(list(RAW))
    raw = pd.Series([c if d < pd.Timestamp(EX) else c * factor * 53.73 / 49.92
                     for d, c in zip(idx, RAW.values())], index=idx)
    frame = pd.DataFrame({"Close": raw, "Volume": 1_000_000}, index=idx)

    def reference(ticker: str, start: str, end: str) -> pd.DataFrame:
        return pd.DataFrame({"Close": raw}, index=idx)

    out = _restater(spinoff, reference=reference).restate("CBSH", frame)
    assert out.loc["2026-11-30", "Close"] == pytest.approx(raw.loc["2026-11-30"] * factor)
    assert (out["Volume"] == 1_000_000).all()


SHARE_SPLITS = [(30, 1), (50, 1), (100, 1), (1, 30), (20, 1), (3, 2), (4, 5), (1, 1.05), (50, 51), (100, 103),
                (1, 1.5), (1, 2.0)]
#: Spin-off and other distribution adjustment factors polygon writes as split
#: ratios. CCBC 1:1.2 and GE 1.25 reduce to clean fractions (6/5, 5/4).
DISTRIBUTIONS = [(1, 1.2), (1, 1.25), (1000, 1061), (100, 239), (1000, 1226), (1000, 1260), (1, 1.0517),
                 (1000, 985), (20.625, 21.625)]


@pytest.mark.parametrize("ratio", SHARE_SPLITS)
def test_share_split_ratios_are_share_splits(ratio: tuple[float, float]):
    from corporate_actions.share_split import is_share_split

    assert is_share_split(*ratio)


@pytest.mark.parametrize("ratio", DISTRIBUTIONS)
def test_distribution_with_a_clean_fraction_ratio_is_not_a_share_split(ratio: tuple[float, float]):
    from corporate_actions.share_split import is_share_split

    assert not is_share_split(*ratio)


@pytest.mark.parametrize("ratio", [(1, 1.2), (1, 1.25)])
def test_ccbc_and_ge_distribution_records_never_restate_volume(ratio: tuple[float, float]):
    """CCBC 1:1.2 and GE 1.25 are spin-off adjustments: price moves, volume does not."""
    from corporate_actions import restate_series_for_splits

    idx = pd.bdate_range(end="2026-10-02", periods=10)
    frame = pd.DataFrame({"Close": 10.0, "Volume": 3_000_000.0}, index=idx)
    ex = idx[5].strftime("%Y-%m-%d")
    out = restate_series_for_splits(frame, [{"execution_date": ex, "split_from": ratio[0], "split_to": ratio[1]}])
    assert out.loc[idx[0], "Close"] == pytest.approx(10.0 * ratio[0] / ratio[1])
    assert (out["Volume"] == 3_000_000.0).all()


def test_rebuild_refuses_two_ratios_for_one_ticker_and_ex_date_instead_of_compounding(caplog):
    """The weekly rebuild must apply the restater's one-action-per-ex-date refusal
    too: two ratios on one ex-date cannot both be right, and applying both
    compounds the factor."""
    from features import compute as _c

    clash = CorporateAction.from_split("CBSH", EX, 2, 1)
    registry = _Registry()
    cache = _vendor_frame(adjusted=False)
    with caplog.at_level(logging.ERROR):
        out, later, restated = _c._settle_cache_splits(
            "CBSH", [STOCK_DIVIDEND, clash], cache.copy(),
            registry=registry, run_id="r", checker=_restater(),  # pyright: ignore[reportArgumentType] - minimal registry fake
        )
    pd.testing.assert_frame_equal(out, cache)
    assert later == [] and restated is False
    assert registry.marked == []
    assert "conflicting split ratios" in caplog.text


def test_duplicate_scan_rows_restate_once_and_conflicting_ratios_restate_none():
    twin = CorporateAction.from_split("CBSH", EX, 1, 1.05)
    out = _restater(STOCK_DIVIDEND, twin).restate("CBSH", _vendor_frame(adjusted=False))
    assert out.loc["2026-11-30", "Close"] == pytest.approx(53.73 / 1.05)

    clash = CorporateAction.from_split("CBSH", EX, 2, 1)
    restater = _restater(STOCK_DIVIDEND, clash)
    vendor = _vendor_frame(adjusted=False)
    pd.testing.assert_frame_equal(restater.restate("CBSH", vendor), vendor)
    assert "conflicting split ratios" in restater.unverified["CBSH"][EX]


class _CarryS3:
    """The stored cache parquet plus the persisted scans for the hole's neighbours."""

    def __init__(self, cache: pd.DataFrame) -> None:
        self.cache = cache
        scan = {"complete": True, "splits": [
            {"ticker": "CBSH", "execution_date": EX, "split_from": 1, "split_to": 1.05},
        ], "dividends_ex": []}
        self.scans = {"2026-11-30": {"complete": True, "splits": [], "dividends_ex": []}, EX: scan}

    def get_object(self, Bucket: str, Key: str) -> dict:
        import json

        if Key.startswith("corporate_actions/scans/"):
            day = Key.rsplit("/", 1)[1][:-5]
            if day in self.scans:
                return {"Body": io.BytesIO(json.dumps(self.scans[day]).encode())}
        if Key == "cache/CBSH.parquet":
            buf = io.BytesIO()
            self.cache.to_parquet(buf)
            return {"Body": io.BytesIO(buf.getvalue())}
        raise KeyError(Key)


def test_a_carried_forward_hole_beside_a_restated_split_is_stable_across_refreshes():
    """CBSH 2026-11-30: the vendor omits the session, the hole filler carries it
    from the (restated) cache, and the restater restates the frame. Before the
    filler's volume followed the kind of change, the bar's volume grew 5% a run."""
    from collectors.price_cache_holes import SessionHoleFiller

    vendor_full = _vendor_frame(adjusted=False)
    vendor_full["Volume"] = [1_000_000 + 1_000 * i for i in range(len(vendor_full))]
    vendor = vendor_full.drop(pd.Timestamp("2026-11-30"))
    s3 = _CarryS3(vendor_full)  # the first stored copy is the vendor's, unadjusted
    published = []
    for _ in range(3):
        filler = SessionHoleFiller(
            s3, "b", window_start=date(2026, 11, 24), expected_last=date(2026, 12, 3),
            cache_keys=lambda t: ["cache/CBSH.parquet"],
        )
        filled = filler.fill("CBSH", vendor.copy())
        assert filler.filled == {"CBSH": {date(2026, 11, 30): "cache"}}
        s3.cache = _restater(STOCK_DIVIDEND).restate("CBSH", filled)
        published += [s3.cache.loc["2026-11-30"]]
    first, *later = published
    assert first["Close"] == pytest.approx(53.73 / 1.05)
    assert first["Volume"] == round(vendor_full.loc["2026-11-30", "Volume"] * 1.05)
    for row in later:
        assert row["Close"] == pytest.approx(first["Close"])
        assert row["Volume"] == first["Volume"]



# ── The filler refuses to guess a near-1 factor's effect on volume ──────────


@pytest.mark.parametrize(
    ("k", "ratios", "expected"),
    [
        (1.05, [1 / 1.05], 1 / 1.05),  # CBSH: stock dividend, measured on the neighbour
        (1.02, [1 / 1.02], 1 / 1.02),  # a 2% stock dividend still resolves
        (0.99, [1.0], 1.0),  # cash dividend: volume kept
        (1.003, [float("nan")], 1.0),  # immaterial factor
    ],
)
def test_volume_scale_resolves_only_clear_evidence(k: float, ratios: list[float], expected: float):
    from collectors.price_cache_holes import _volume_scale  # pyright: ignore[reportPrivateUsage]

    assert _volume_scale(k, ratios) == pytest.approx(expected)


@pytest.mark.parametrize(
    "ratios",
    [
        [float("nan")],  # neighbour volume missing or unreadable
        [0.0],  # zero volume
        [],  # no Volume column at all
        [0.981],  # 1/k plus a 3% vendor revision: near neither answer
        [1.0, 1 / 1.05],  # the two neighbours disagree
    ],
)
def test_near_one_factor_with_ambiguous_volume_evidence_is_refused(ratios: list[float]):
    """Falling back to "keep volume" for a near-1 factor is the B1 compounding."""
    from collectors.price_cache_holes import _volume_scale  # pyright: ignore[reportPrivateUsage]

    assert _volume_scale(1.05, ratios) is None


@pytest.mark.parametrize("k", [100 / 239, 1 / 1.25, 1 / 1.2, 0.5])
def test_far_factor_without_volume_evidence_never_moves_volume_for_a_distribution(k: float):
    """A measured price factor cannot tell a spin-off (100:239, GE 1.25, CCBC
    1:1.2) from a split, so with no usable neighbour volume it is refused, never
    read as a split by its size."""
    from collectors.price_cache_holes import _volume_scale  # pyright: ignore[reportPrivateUsage]

    assert _volume_scale(k, [float("nan")]) is None
    assert _volume_scale(k, [1.0]) == 1.0  # the neighbour shows volume unchanged: a distribution


def test_a_refused_volume_fills_price_only_and_reports_ticker_date_and_k(caplog):
    """The session is still filled (dropping it trips the universe row-loss
    guard) with the right price and no volume, and the run says so at ERROR."""
    from collectors.price_cache_holes import SessionHoleFiller

    vendor_full = _vendor_frame(adjusted=False)
    vendor = vendor_full.drop(pd.Timestamp("2026-11-30"))
    stored = _restater(STOCK_DIVIDEND).restate("CBSH", vendor_full)
    stored["Volume"] = stored["Volume"].astype("float64")
    stored.loc["2026-11-27", "Volume"] = float("nan")  # the hole's own-side neighbour has no volume
    filler = SessionHoleFiller(
        _CarryS3(stored), "b", window_start=date(2026, 11, 24), expected_last=date(2026, 12, 3),
        cache_keys=lambda t: ["cache/CBSH.parquet"],
    )
    filled = filler.fill("CBSH", vendor.copy())
    row = filled.loc["2026-11-30"]
    assert row["Close"] == pytest.approx(53.73)  # back on the vendor's basis
    assert pd.isna(row["Volume"])
    with caplog.at_level(logging.ERROR):
        summary = filler.report()
    assert summary["volume_refused"] == 1
    assert "CBSH" in caplog.text and "2026-11-30" in caplog.text and "1.05" in caplog.text
