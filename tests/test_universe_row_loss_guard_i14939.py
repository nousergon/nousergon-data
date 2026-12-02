"""alpha-engine-config-I14939: a weekly full-history rewrite must refuse to drop
existing dated rows; the daily heal must see row loss in a wide trailing window;
the restore script must read back what it wrote."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from builders import backfill as bf
from scripts import restore_universe_rows as restore_mod
import weekly_collector


def _frame(dates: list[str], close0: float = 100.0) -> pd.DataFrame:
    idx = pd.DatetimeIndex(pd.to_datetime(dates), name="date")
    return pd.DataFrame(
        {"Close": [close0 + i for i in range(len(dates))], "Volume": 1.0}, index=idx
    )


class FakeLib:
    """Minimal ArcticDB-library stand-in with versions and update()."""

    def __init__(self, versions: dict[str, list[pd.DataFrame]]):
        self.versions = versions
        self.writes: list[str] = []

    def has_symbol(self, s: str) -> bool:
        return s in self.versions

    def list_symbols(self) -> list[str]:
        return list(self.versions)

    def read(self, s: str, as_of: int | None = None, columns=None):
        if s not in self.versions:
            raise KeyError(s)
        frames = self.versions[s]
        df = frames[-1] if as_of is None else frames[as_of]
        out = MagicMock()
        out.data = df[columns] if columns else df
        return out

    def tail(self, s: str, n: int = 5, **_):
        out = MagicMock()
        out.data = self.versions[s][-1].tail(n)
        return out

    def write(self, s: str, df: pd.DataFrame) -> None:
        self.writes.append(s)
        self.versions.setdefault(s, []).append(df)

    def update(self, s: str, df: pd.DataFrame) -> None:
        head = self.versions[s][-1]
        self.versions[s].append(pd.concat([head, df]).sort_index())


DAYS = ["2026-11-19", "2026-11-20", "2026-11-23", "2026-11-24", "2026-11-25", "2026-11-27"]


class TestRewriteGuard:
    def test_a_rewrite_that_drops_existing_rows_is_refused(self):
        lib = FakeLib({"SNDK": [_frame(DAYS)]})
        planned = _frame([DAYS[0], DAYS[4], DAYS[5]])  # 11-20, 23, 24 dropped
        lost = bf._universe_row_loss(lib, "SNDK", planned)
        assert lost == ["2026-11-20", "2026-11-23", "2026-11-24"]

    def test_a_superset_rewrite_is_allowed(self):
        lib = FakeLib({"SNDK": [_frame(DAYS)]})
        assert bf._universe_row_loss(lib, "SNDK", _frame([*DAYS, "2026-11-30"])) == []

    def test_rows_older_than_the_rolling_window_may_slide_off(self):
        lib = FakeLib({"SNDK": [_frame(DAYS)]})
        assert bf._universe_row_loss(lib, "SNDK", _frame(DAYS[2:])) == []

    def test_a_dropped_tail_row_is_refused(self):
        lib = FakeLib({"SNDK": [_frame(DAYS)]})
        assert bf._universe_row_loss(lib, "SNDK", _frame(DAYS[:-1])) == ["2026-11-27"]

    def test_a_new_symbol_is_a_first_write(self):
        assert bf._universe_row_loss(FakeLib({}), "NEW", _frame(DAYS)) == []

    def test_an_unreadable_existing_symbol_fails_closed(self):
        lib = FakeLib({"SNDK": [_frame(DAYS)]})
        lib.read = MagicMock(side_effect=OSError("boom"))
        with pytest.raises(RuntimeError, match="could not read"):
            bf._universe_row_loss(lib, "SNDK", _frame(DAYS))

    def test_error_names_the_incident_class(self):
        assert issubclass(bf.UniverseRowLossError, RuntimeError)


class TestHealDetector:
    def _libs(self, sndk_days: list[str]):
        macro = FakeLib({"SPY": [_frame(DAYS)]})
        uni = FakeLib({"SNDK": [_frame(sndk_days)], "AAPL": [_frame(DAYS)]})
        return macro, uni

    def _run(self, macro, uni):
        with patch("store.arctic_store.get_macro_lib", return_value=macro), patch(
            "store.arctic_store.get_universe_lib", return_value=uni
        ), patch("features.compute.admits_universe_write", return_value=True):
            return weekly_collector._detect_universe_row_loss("bkt", "2026-11-30")

    def test_interior_loss_in_the_trailing_window_is_found(self):
        macro, uni = self._libs([DAYS[0], DAYS[4], DAYS[5]])
        assert self._run(macro, uni) == {"SNDK": ["2026-11-20", "2026-11-23", "2026-11-24"]}

    def test_a_complete_universe_reports_nothing(self):
        macro, uni = self._libs(DAYS)
        assert self._run(macro, uni) == {}

    def test_a_late_listing_is_not_row_loss(self):
        macro, uni = self._libs(DAYS[3:])
        assert self._run(macro, uni) == {}


class TestRestoreScript:
    def _lib(self):
        full = _frame(DAYS)
        head = full.drop(pd.to_datetime(["2026-11-20", "2026-11-23", "2026-11-24"]))
        return FakeLib({"SNDK": [full, head]}), full

    def test_dry_run_writes_nothing(self):
        lib, _ = self._lib()
        out = restore_mod.restore(lib, "SNDK", 0, ["2026-11-20", "2026-11-23"], apply=False)
        assert out["to_restore"] == ["2026-11-20", "2026-11-23"] and not out["applied"]
        assert len(lib.versions["SNDK"]) == 2

    def test_apply_restores_and_reads_back(self):
        lib, full = self._lib()
        out = restore_mod.restore(
            lib, "SNDK", 0, ["2026-11-20", "2026-11-23", "2026-11-24"], apply=True
        )
        assert out["applied"]
        assert lib.versions["SNDK"][-1]["Close"].tolist() == full["Close"].tolist()

    def test_second_run_is_a_noop(self):
        lib, _ = self._lib()
        args = (lib, "SNDK", 0, ["2026-11-20"])
        restore_mod.restore(*args, apply=True)
        n = len(lib.versions["SNDK"])
        assert restore_mod.restore(*args, apply=True)["to_restore"] == []
        assert len(lib.versions["SNDK"]) == n

    def test_a_date_the_source_lacks_refuses(self):
        lib, _ = self._lib()
        with pytest.raises(RuntimeError, match="no row"):
            restore_mod.restore(lib, "SNDK", 0, ["2026-11-21"], apply=True)

    def test_a_failed_readback_raises(self):
        lib, _ = self._lib()
        lib.update = lambda s, df: None  # write silently lost
        with pytest.raises(RuntimeError, match="read-back FAILED"):
            restore_mod.restore(lib, "SNDK", 0, ["2026-11-20"], apply=True)
