"""``_load_cached_alternative`` must read the WHOLE partition and say so.

alpha-engine-config-I5811. The reader used to call ``list_objects_v2`` once
with ``MaxKeys=200`` and no pagination, so a 903-ticker partition resolved to
the alphabetically-first 200 and every ticker past the cut got 0.0 for all
seven registered ``alternative``-family features — indistinguishable from a
genuine zero, in every one of the five feature-store writers.

The regression test that matters is the first one: it fails against the old
implementation for exactly the production reason (partition > 200).
"""

from __future__ import annotations

import json

import pytest

from features.compute import (
    AlternativeCoverageError,
    _load_cached_alternative,
)


PREFIX = "market_data/weekly/2026-07-30/alternative/"


def _payload(ticker: str) -> dict:
    return {
        "ticker": ticker,
        "eps_revision": {
            "surprise_pct": 1.5,  # percent-point (1.5%) — see I7569
            "days_since_earnings": 0.25,
            "revision_4w": 0.02,
            "streak": 3,
        },
        # Real producer shape (alpha-engine-config-I7569): a list of
        # per-quarter surprises, not a scalar "surprise_pct" key. Present
        # here only to prove the fallback path is never reached while
        # eps_revision.surprise_pct is set above.
        "analyst_consensus": {
            "earnings_surprises": [{"date": "2026-07-15", "actual": 1.0, "estimated": 0.9, "surprise_pct": 9.9}],
        },
        "options_flow": {
            "put_call_ratio": 0.8,
            "iv_rank": 0.4,
            "expected_move_pct": 0.05,
        },
    }


class _Body:
    def __init__(self, raw: bytes) -> None:
        self._raw = raw

    def read(self) -> bytes:
        return self._raw


class _Paginator:
    """Pages at 1000 keys, matching the real list_objects_v2 page size."""

    def __init__(self, keys: list[str]) -> None:
        self._keys = keys

    def paginate(self, **_kwargs):
        for start in range(0, len(self._keys), 1000):
            yield {"Contents": [{"Key": k} for k in self._keys[start:start + 1000]]}


class FakeS3:
    """Minimal S3 double: latest_weekly pointer, per-ticker objects, manifest."""

    def __init__(
        self,
        tickers: list[str],
        *,
        manifest_count: int | None = None,
        unreadable: set[str] | None = None,
        omit_manifest: bool = False,
    ) -> None:
        self.tickers = tickers
        self.manifest_count = len(tickers) if manifest_count is None else manifest_count
        self.unreadable = unreadable or set()
        self.omit_manifest = omit_manifest
        self.list_calls = 0

    def _keys(self) -> list[str]:
        # Sorted, like S3 returns them — the old cap took the first 200 of these.
        return sorted(f"{PREFIX}{t}.json" for t in self.tickers) + [f"{PREFIX}manifest.json"]

    def get_paginator(self, name: str) -> _Paginator:
        assert name == "list_objects_v2"
        self.list_calls += 1
        return _Paginator(self._keys())

    def list_objects_v2(self, **kwargs):  # pragma: no cover - old code path only
        raise AssertionError(
            "unpaginated list_objects_v2 is the defect this module tests for"
        )

    def get_object(self, Bucket: str, Key: str):  # noqa: N803 - boto3 kwarg casing
        if Key == "market_data/latest_weekly.json":
            return {"Body": _Body(json.dumps({"date": "2026-07-30"}).encode())}
        if Key == f"{PREFIX}manifest.json":
            if self.omit_manifest:
                raise KeyError(Key)
            return {
                "Body": _Body(
                    json.dumps({
                        "run_date": "2026-07-30",
                        "tickers_requested": self.manifest_count,
                        "tickers_succeeded": self.manifest_count,
                    }).encode()
                )
            }
        ticker = Key.split("/")[-1].replace(".json", "")
        if ticker in self.unreadable:
            raise RuntimeError("simulated S3 read failure")
        if ticker not in self.tickers:
            raise KeyError(Key)
        return {"Body": _Body(json.dumps(_payload(ticker)).encode())}


def _universe(n: int) -> list[str]:
    """N distinct tickers whose sort order spans the whole alphabet."""
    return [f"{chr(65 + i // 26)}{chr(65 + i % 26)}{i:04d}" for i in range(n)]


def test_reads_every_ticker_past_the_old_200_cap():
    """The regression. 903 objects in, 903 tickers out — not 200."""
    tickers = _universe(903)
    s3 = FakeS3(tickers)

    alt = _load_cached_alternative(s3, "alpha-engine-research")

    assert len(alt) == 903
    assert set(alt) == set(tickers)
    # The tail of the alphabet is what the cap silently dropped.
    # 1.5 percent-point -> 0.015 decimal pct (I7569 unit conversion).
    assert alt[sorted(tickers)[-1]]["earnings"]["surprise_pct"] == pytest.approx(0.015)


def test_paginates_beyond_one_list_page():
    """More than 1000 keys must still resolve fully."""
    tickers = _universe(1500)
    alt = _load_cached_alternative(FakeS3(tickers), "alpha-engine-research")
    assert len(alt) == 1500


def test_zero_loaded_against_a_nonempty_manifest_raises():
    """Provably-published data that reads as nothing is a red run, not 0.0s."""
    tickers = _universe(10)
    s3 = FakeS3(tickers, unreadable=set(tickers))

    with pytest.raises(AlternativeCoverageError) as exc:
        _load_cached_alternative(s3, "alpha-engine-research")

    assert "loaded ZERO" in str(exc.value)


def test_partial_shortfall_is_reported_at_error_but_does_not_raise(caplog):
    """A provider hiccup degrades loudly; it does not fail the daily append."""
    tickers = _universe(100)
    s3 = FakeS3(tickers, unreadable=set(sorted(tickers)[:5]))

    with caplog.at_level("ERROR"):
        alt = _load_cached_alternative(s3, "alpha-engine-research")

    assert len(alt) == 95
    text = caplog.text
    assert "coverage SHORTFALL" in text
    assert "95 of 100" in text
    # The consequence is named, not just the count: NaN in the snapshot, not
    # 0.0 (alpha-engine-config-I13103).
    assert "NaN" in text
    assert alt.short is True


def test_unreadable_objects_are_named_not_swallowed(caplog):
    tickers = _universe(20)
    s3 = FakeS3(tickers, unreadable={sorted(tickers)[0]})

    with caplog.at_level("ERROR"):
        _load_cached_alternative(s3, "alpha-engine-research")

    assert "objects unreadable" in caplog.text
    assert sorted(tickers)[0] in caplog.text


def test_missing_manifest_warns_that_under_read_is_undetectable(caplog):
    tickers = _universe(30)
    s3 = FakeS3(tickers, omit_manifest=True)

    with caplog.at_level("WARNING"):
        alt = _load_cached_alternative(s3, "alpha-engine-research")

    assert len(alt) == 30
    assert "no producer count to reconcile against" in caplog.text


def test_null_subsection_does_not_drop_the_ticker():
    """A present-but-null section used to raise and be swallowed per-ticker."""
    tickers = ["AAA0000"]
    s3 = FakeS3(tickers)
    original = s3.get_object

    def _with_null_sections(Bucket: str, Key: str):  # noqa: N803
        if Key.endswith("AAA0000.json"):
            return {
                "Body": _Body(
                    json.dumps({
                        "ticker": "AAA0000",
                        "eps_revision": None,
                        "analyst_consensus": None,
                        "options_flow": None,
                    }).encode()
                )
            }
        return original(Bucket=Bucket, Key=Key)

    s3.get_object = _with_null_sections

    alt = _load_cached_alternative(s3, "alpha-engine-research")

    assert "AAA0000" in alt
    assert alt["AAA0000"]["earnings"]["surprise_pct"] == 0.0
    assert alt["AAA0000"]["options"]["iv_rank"] is None


# ── alpha-engine-config-I12879: a failed pointer load is not "no alt data" ──


class _PointerFailS3(FakeS3):
    def __init__(self, tickers, *, pointer):
        super().__init__(tickers)
        self.pointer = pointer

    def get_object(self, Bucket: str, Key: str):  # noqa: N803 - boto3 kwarg casing
        if Key == "market_data/latest_weekly.json":
            if isinstance(self.pointer, Exception):
                raise self.pointer
            return {"Body": _Body(self.pointer)}
        return super().get_object(Bucket=Bucket, Key=Key)


@pytest.mark.parametrize(
    "pointer",
    [
        RuntimeError("simulated S3 read failure"),
        b"{not json",
        json.dumps({}).encode(),
        json.dumps({"date": ""}).encode(),
    ],
    ids=["unreadable", "unparseable", "no-date", "empty-date"],
)
def test_failed_latest_weekly_load_raises_instead_of_zeroing(pointer):
    """Was `return {}` with a WARNING: every alternative feature read 0.0 for
    the whole universe, indistinguishable from a genuine zero."""
    s3 = _PointerFailS3(_universe(10), pointer=pointer)
    with pytest.raises(AlternativeCoverageError):
        _load_cached_alternative(s3, "alpha-engine-research")


def test_failed_listing_raises_instead_of_zeroing():
    class _ListFail(FakeS3):
        def get_paginator(self, name):
            raise RuntimeError("simulated ListObjectsV2 failure")

    with pytest.raises(AlternativeCoverageError) as exc:
        _load_cached_alternative(_ListFail(_universe(10)), "alpha-engine-research")
    assert "ListObjectsV2" in str(exc.value)


# ── alpha-engine-config-I15910: Phase 1 advanced latest_weekly.json while Phase 2 failed ──


class _MultiPartitionS3:
    """Fake S3 with multiple ``market_data/weekly/<date>/alternative/`` partitions."""

    def __init__(
        self,
        *,
        latest_date: str,
        partitions: dict[str, dict[str, bytes]],
    ) -> None:
        self._latest_date = latest_date
        self._partitions = partitions

    def get_paginator(self, name: str):
        assert name == "list_objects_v2"
        partitions = self._partitions

        class _MultiPaginator:
            def paginate(self, *, Bucket: str, Prefix: str, Delimiter: str = ""):  # noqa: N803
                if Delimiter == "/" and Prefix == "market_data/weekly/":
                    yield {
                        "CommonPrefixes": [
                            {"Prefix": f"market_data/weekly/{d}/"} for d in sorted(partitions)
                        ]
                    }
                    return
                matched: list[dict[str, str]] = []
                for d, files in partitions.items():
                    base = f"market_data/weekly/{d}/alternative/"
                    for fname in sorted(files):
                        key = base + fname
                        if key.startswith(Prefix):
                            matched.append({"Key": key})
                yield {"Contents": matched}

        return _MultiPaginator()

    def get_object(self, Bucket: str, Key: str):  # noqa: N803
        if Key == "market_data/latest_weekly.json":
            return {"Body": _Body(json.dumps({"date": self._latest_date}).encode())}
        for d, files in self._partitions.items():
            base = f"market_data/weekly/{d}/alternative/"
            if Key.startswith(base):
                fname = Key[len(base):]
                if fname in files:
                    return {"Body": _Body(files[fname])}
        raise KeyError(Key)


def _partition_files(tickers: list[str], *, include_scope: bool = False) -> dict[str, bytes]:
    files = {f"{t}.json": json.dumps(_payload(t)).encode() for t in tickers}
    files["manifest.json"] = json.dumps({"tickers_succeeded": len(tickers)}).encode()
    if include_scope:
        files["scope.json"] = json.dumps({"tickers": tickers, "count": len(tickers)}).encode()
    return files


def test_empty_latest_weekly_alt_partition_falls_back_to_prior_weekly_partition(caplog):
    """alpha-engine-config-I15910: Phase 1 advanced latest_weekly.json to 2026-12-05
    while Phase 2 failed leaving 2026-12-05/alternative/ empty. D31 must load
    2026-11-28/alternative/ (with partition_date='2026-11-28') instead of returning
    an empty load that nulls all 7 alternative columns across 898 tickers."""
    tickers = _universe(12)
    s3 = _MultiPartitionS3(
        latest_date="2026-12-05",
        partitions={
            "2026-11-21": _partition_files(_universe(5)),
            "2026-11-28": _partition_files(tickers, include_scope=True),
            "2026-12-05": {},
        },
    )

    with caplog.at_level("WARNING"):
        alt = _load_cached_alternative(s3, "alpha-engine-research")

    assert alt.partition_date == "2026-11-28"
    assert set(alt) == set(tickers)
    assert "scope" not in alt
    assert alt.short is False
    assert "2026-12-05" in caplog.text and "2026-11-28" in caplog.text


def test_scope_json_only_in_latest_weekly_alt_partition_is_ignored_and_falls_back():
    """Phase 2 writes scope.json before its first ticker; a failed Phase 2 leaves
    scope.json alone. It must not be parsed as ticker 'scope', and must trigger
    fallback to the prior published weekly partition."""
    tickers = _universe(8)
    s3 = _MultiPartitionS3(
        latest_date="2026-12-05",
        partitions={
            "2026-11-28": _partition_files(tickers),
            "2026-12-05": {
                "scope.json": json.dumps({"tickers": tickers, "count": len(tickers)}).encode(),
            },
        },
    )

    alt = _load_cached_alternative(s3, "alpha-engine-research")

    assert alt.partition_date == "2026-11-28"
    assert set(alt) == set(tickers)
    assert "scope" not in alt


def test_zero_succeeded_manifest_in_latest_weekly_alt_partition_falls_back_to_prior():
    """A failed Phase 2 manifest recording tickers_succeeded=0 falls back to the
    prior published partition instead of returning 0 tickers."""
    tickers = _universe(6)
    s3 = _MultiPartitionS3(
        latest_date="2026-12-05",
        partitions={
            "2026-11-28": _partition_files(tickers),
            "2026-12-05": {
                "manifest.json": json.dumps({"tickers_succeeded": 0}).encode(),
            },
        },
    )

    alt = _load_cached_alternative(s3, "alpha-engine-research")

    assert alt.partition_date == "2026-11-28"
    assert set(alt) == set(tickers)


def test_empty_latest_weekly_alt_partition_with_no_prior_partition_raises():
    """When neither latest_date nor any prior weekly partition holds alternative
    data, raise AlternativeCoverageError instead of returning empty {}."""
    s3 = _MultiPartitionS3(
        latest_date="2026-12-05",
        partitions={"2026-12-05": {}},
    )

    with pytest.raises(AlternativeCoverageError, match="no prior weekly alternative partition"):
        _load_cached_alternative(s3, "alpha-engine-research")


def test_fallback_partition_populates_all_seven_alt_columns_and_ages_from_actual_partition_date(
    monkeypatch,
):
    """End-to-end via build_feature_frame: when 2026-12-05/alternative/ is empty,
    all 7 alternative columns are populated from 2026-11-28 and days_since_earnings
    ages from 2026-11-28 (12 calendar days to 2026-12-10), not 2026-12-05."""
    import numpy as np
    import pandas as pd

    from features import compute

    tickers = ["AAA0000", "BBB0001"]
    idx = pd.bdate_range(end="2026-12-10", periods=300)

    def _stock(seed: int) -> pd.DataFrame:
        rng = np.random.default_rng(seed)
        close = 100.0 * np.exp(np.cumsum(rng.normal(0.0003, 0.015, len(idx))))
        return pd.DataFrame(
            {
                "Open": close * 0.999,
                "High": close * 1.01,
                "Low": close * 0.99,
                "Close": close,
                "Volume": rng.integers(1_000_000, 5_000_000, len(idx)).astype(float),
            },
            index=idx,
        )

    spy = _stock(999)
    price_data = {t: _stock(i) for i, t in enumerate(tickers)}
    price_data["SPY"] = spy
    payloads = {}
    for t in tickers:
        p = _payload(t)
        p["eps_revision"]["days_since_earnings"] = 10
        payloads[f"{t}.json"] = json.dumps(p).encode()
    payloads["manifest.json"] = json.dumps({"tickers_succeeded": len(tickers)}).encode()

    s3 = _MultiPartitionS3(
        latest_date="2026-12-05",
        partitions={"2026-11-28": payloads, "2026-12-05": {}},
    )
    monkeypatch.setattr(
        compute, "_load_prices_and_macro",
        lambda *_a, **_kw: (dict(price_data), {"SPY": spy["Close"]}),
    )
    monkeypatch.setattr(compute, "_load_sector_map", lambda *_a: {})
    monkeypatch.setattr(compute, "_load_sub_sector_etf_map", lambda *_a: {})
    monkeypatch.setattr(compute, "_load_cached_fundamentals", lambda *_a: {})

    build = compute.build_feature_frame("2026-12-10", "alpha-engine-research", s3=s3)
    df = build.features_df.set_index("ticker")

    assert build.alt_data_missing == ()
    assert build.alt_load_short is False
    for col in compute.ALTERNATIVE_FEATURES:
        assert df[col].notna().all(), f"{col} unexpectedly null"
    # 10 days as of 2026-11-28 + 12 elapsed calendar days to 2026-12-10 = 22 / 90.
    assert df.loc["AAA0000", "days_since_earnings"] == pytest.approx(22.0 / 90.0)



def test_fallback_refuses_a_prior_partition_older_than_the_age_cap():
    """A prior partition more than 14 days before latest_weekly.json is not
    served: a long Phase 2 outage still fails the run instead of feeding
    ever-older alternative data."""
    s3 = _MultiPartitionS3(
        latest_date="2026-12-05",
        partitions={
            "2026-11-14": _partition_files(_universe(6)),
            "2026-12-05": {},
        },
    )

    with pytest.raises(AlternativeCoverageError, match="within 14 days"):
        _load_cached_alternative(s3, "alpha-engine-research")


@pytest.mark.parametrize("prior, age, pages", [("2026-11-28", 7, True), ("2026-12-01", 4, False)])
def test_a_week_old_fallback_pages_naming_the_dated_rerun(caplog, prior, age, pages):
    """alpha-engine-config-I16662: on 2026-12-22 D31 had served a fallback
    partition for three weeks at WARNING before the 14-day cap stopped the
    order book. A fallback >= 7 days old logs at ERROR (the flow-doctor page)
    and names the repair; the age is recorded on the load."""
    s3 = _MultiPartitionS3(
        latest_date="2026-12-05",
        partitions={prior: _partition_files(_universe(4)), "2026-12-05": {}},
    )

    with caplog.at_level("WARNING"):
        alt = _load_cached_alternative(s3, "alpha-engine-research")

    assert alt.fallback_age_days == age
    errors = [r for r in caplog.records if r.levelname == "ERROR"]
    if pages:
        [record] = errors
        assert "run alternative-phase-two-dated for 2026-12-05" in record.getMessage()
    else:
        assert errors == []
