"""The institutional-ownership producer takes its universe from the weekly
constituents and refuses an old one (strategy#256: it read a list frozen on
2026-10-23 for two months without noticing)."""

from __future__ import annotations

import json
from datetime import date

import pytest

from data.derived.inst_ownership import (
    UniverseUnavailable,
    load_universe_from_constituents,
)


class _Body:
    def __init__(self, data: bytes) -> None:
        self._data = data

    def read(self) -> bytes:
        return self._data


class _InMemoryS3:
    def __init__(self, objects: dict[str, bytes]) -> None:
        self._store = objects

    def get_object(self, *, Bucket: str, Key: str) -> dict[str, _Body]:  # noqa: N803, ARG002
        if Key not in self._store:
            raise KeyError(f"NoSuchKey: {Key}")
        return {"Body": _Body(self._store[Key])}


def _s3(weekly_date: str, tickers: list[str]) -> _InMemoryS3:
    prefix = f"market_data/weekly/{weekly_date}/"
    return _InMemoryS3({
        "market_data/latest_weekly.json": json.dumps({"date": weekly_date, "s3_prefix": prefix}).encode(),
        f"{prefix}constituents.json": json.dumps({"date": weekly_date, "tickers": tickers}).encode(),
    })


def test_universe_is_the_latest_weekly_constituents_sorted_uppercased() -> None:
    tickers, weekly = load_universe_from_constituents(
        s3_client=_s3("2026-12-24", ["msft", "AAPL", "LNG"]), bucket="b", today=date(2026, 12, 26)
    )
    assert (tickers, weekly) == (["AAPL", "LNG", "MSFT"], "2026-12-24")


def test_a_universe_older_than_the_age_limit_is_refused_not_used() -> None:
    with pytest.raises(UniverseUnavailable, match="days old") as refused:
        load_universe_from_constituents(
            s3_client=_s3("2026-10-23", ["AAPL"]), bucket="b", today=date(2026, 12, 26)
        )
    # The dated file was read, so the manifest must be able to record it.
    assert refused.value.weekly_date == "2026-10-23"


def test_a_missing_pointer_is_refused() -> None:
    with pytest.raises(UniverseUnavailable, match="unreadable"):
        load_universe_from_constituents(s3_client=_InMemoryS3({}), bucket="b", today=date(2026, 12, 26))
