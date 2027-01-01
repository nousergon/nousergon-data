"""Tests for Gate A orchestrators (run_news_pipeline + run_analyst_pipeline)
+ the shared --from-signals helper.

Covers the per-CLI orchestration shape — heavier integration of the
underlying modules (NewsAggregator + NLP pipeline + parquet writer +
RAG ingest + analyst snapshotter + revisions computer) is already
tested in their respective Wave 1 PRs.
"""

from __future__ import annotations

import json
import sys
from datetime import date, datetime, timezone
from io import BytesIO
from unittest.mock import AsyncMock, MagicMock, patch

import pytest


# ── _rag_scope ────────────────────────────────────────────────────────


class TestLoadRagScope:
    TODAY = date(2026, 12, 26)

    def _s3(self, *, feeds=None, holdings=("HELD",), held_yf=None):
        """Crucible's store and Metron's holdings; the listing honours Prefix and StartAfter as S3 does."""
        feeds = {"2026-12-24": ["msft", "AAPL"]} if feeds is None else feeds
        payloads = {f"crucible/universe/{d}/members.json": {"members": m} for d, m in feeds.items()}
        payloads["crucible/universe/declared/2026-12-24/members.json"] = {"symbols": ["WHOLE", "BOARD"]}
        if holdings is not None:
            payloads["metron/holdings_universe.json"] = {
                "as_of": "2026-12-24", "tickers": list(holdings),
                # Metron's yf-priced view of the same held set: foreign
                # listings exchange-suffixed (SU.PA), US lines bare.
                "holdings": [
                    {"yf_symbol": y, "currency": "USD"}
                    for y in (held_yf if held_yf is not None else holdings)
                ],
            }
        s3 = MagicMock()

        def _get(Bucket, Key):
            if Key not in payloads:
                raise RuntimeError(f"NoSuchKey {Key}")
            return {"Body": BytesIO(json.dumps(payloads[Key]).encode())}

        def _list(Bucket, Prefix, StartAfter):
            keys = sorted(k for k in payloads if k.startswith(Prefix) and k > StartAfter)
            written = datetime(2026, 12, 26, 12, 4, tzinfo=timezone.utc)
            return {"Contents": [{"Key": k, "LastModified": written} for k in keys]} if keys else {}

        s3.get_object.side_effect = _get
        s3.list_objects_v2.side_effect = _list
        return s3

    def _scope(self, s3):
        from rag.pipelines._rag_scope import load_rag_scope

        return load_rag_scope(s3_client=s3, today=self.TODAY)

    def test_newest_feed_union_holdings(self):
        scope = self._scope(self._s3(feeds={"2026-12-23": ["OLD"], "2026-12-24": ["msft", "AAPL"]}))
        assert scope["tickers"] == ["AAPL", "HELD", "MSFT"]
        assert scope["run_date"] == "2026-12-24"
        assert scope["generated_at"] == "2026-12-26T12:04:00+00:00"

    def test_a_list_whose_writer_stopped_is_refused(self):
        """2026-10-24 to 12-26: the loads ran on October's ranking and reported full coverage."""
        from rag.pipelines._rag_scope import RagScopeUnavailable

        assert self._scope(self._s3(feeds={"2026-12-16": ["AAPL"]}))["run_date"] == "2026-12-16"
        with pytest.raises(RagScopeUnavailable, match="has stopped"):
            self._scope(self._s3(feeds={"2026-12-15": ["AAPL"]}))

    def test_an_empty_feed_raises_and_never_widens(self):
        from rag.pipelines._rag_scope import RagScopeUnavailable

        with pytest.raises(RagScopeUnavailable, match="names no members"):
            self._scope(self._s3(feeds={"2026-12-23": ["AAPL"], "2026-12-24": []}))

    def test_missing_holdings_degrades_loudly_but_does_not_fail(self, caplog):
        # Held names losing fresh evidence narrows coverage; it cannot corrupt
        # it. Blocking the whole corpus fill on a cross-product artifact is the
        # worse failure — but the gap must be stated, not swallowed.
        with caplog.at_level("WARNING"):
            tickers = self._scope(self._s3(holdings=None))["tickers"]
        assert tickers == ["AAPL", "MSFT"]
        assert any("HELD NAMES WILL NOT BE COVERED" in r.message for r in caplog.records)

    def test_non_equity_identifiers_are_dropped_loudly(self, caplog):
        # Measured live 2026-07-30: the held set carried 912828YK0, a US
        # Treasury CUSIP. Every ingestion source here is equity-only, so it is
        # a wasted request per source per run, forever — and a permanent
        # corpus gap no watermark can close. Dropped, but NAMED.
        s3 = self._s3(holdings=("912828YK0", "HELD"))
        with caplog.at_level("WARNING"):
            scope = self._scope(s3)
        assert "912828YK0" not in scope["tickers"]
        assert scope["counts"]["rejected_non_equity"] == 1
        assert any("912828YK0" in r.message for r in caplog.records)

    def test_symbols_held_only_on_a_foreign_exchange_are_dropped_loudly(self, caplog):
        # 2026-09-25 weekly rehearsal: Metron publishes a held Schneider
        # Electric as yf ``SU.PA`` and bare broker ``SU``. Every source here is
        # US-only, so ``SU`` filled the corpus with SUNCOR's 40-Fs/8-Ks/Form 4s
        # as the position's evidence, and NOVN / RMS (Novartis, Hermès) went
        # to EDGAR as ``No CIK found``. Dropped from the HELD slice, and named.
        s3 = self._s3(
            holdings=("HELD", "SU", "NOVN", "RMS"),
            held_yf=("HELD", "SU.PA", "NOVN.SW", "RMS.PA"),
        )
        with caplog.at_level("WARNING"):
            scope = self._scope(s3)
        assert scope["tickers"] == ["AAPL", "HELD", "MSFT"]
        assert scope["counts"]["rejected_foreign_listing"] == 3
        assert any(
            "foreign-listing" in r.message and "SU" in r.message
            for r in caplog.records
        )

    def test_a_foreign_held_symbol_the_feed_carries_is_kept(self):
        # Only the held slice's bare symbol is wrong. When the feed
        # carries ``SU`` it is Suncor, a US listing, and stays in scope.
        s3 = self._s3(
            feeds={"2026-12-24": ["AAPL", "SU"]},
            holdings=("SU",), held_yf=("SU.PA",),
        )
        assert self._scope(s3)["tickers"] == ["AAPL", "SU"]

    def test_a_symbol_held_on_both_a_us_and_a_foreign_line_is_kept(self):
        # A held US line of the same name keeps the symbol; share classes
        # (BRK-B, dash-spelled by yfinance) and a CVR are not exchange suffixes.
        from rag.pipelines._rag_scope import foreign_only_held_tickers

        payload = {
            "tickers": ["SHEL", "BRK-B", "ATAI.CVR", "BN"],
            "holdings": [
                {"yf_symbol": "SHEL"}, {"yf_symbol": "SHEL.L"},
                {"yf_symbol": "BRK-B"}, {"yf_symbol": "ATAI.CVR"},
                {"yf_symbol": "BN"},
            ],
        }
        assert foreign_only_held_tickers(payload) == []

    def test_share_class_tickers_survive_the_filter(self):
        # BRK.B / BF-B are real, resolvable tickers — the filter must not be
        # so strict that it silently drops legitimate holdings.
        scope = self._scope(self._s3(holdings=("BRK.B", "BF-B")))
        assert {"BRK.B", "BF-B"} <= set(scope["tickers"])
        assert scope["counts"]["rejected_non_equity"] == 0


# ── run_news_pipeline CLI ──────────────────────────────────────────────


class TestRunNewsPipelineCli:
    def test_explicit_tickers_path(self, capsys, monkeypatch):
        """`--tickers` path skips signals.json load and runs through
        with mocks. We verify the orchestration shape, not the
        individual module behavior."""
        from rag.pipelines import run_news_pipeline

        # Mock all 4 downstream modules
        with patch.object(
            run_news_pipeline, "_run_nlp",
            return_value=_empty_nlp_output(),
        ), patch(
            "rag.pipelines.run_news_pipeline._load_ticker_name_map",
            return_value={},
        ), patch(
            # config-I5703: the weekly path uses the ASYNC aggregator now.
            # Patching the sync class here left the REAL aggregator running and
            # reaching the network — which is why this test took ~90s.
            "collectors.news_aggregator_async.AsyncNewsAggregator"
        ) as mock_agg_cls, patch(
            "data.derived.news_aggregates.aggregate_and_write"
        ) as mock_aaw, patch(
            "rag.pipelines.ingest_news.ingest_articles"
        ) as mock_rag_ingest, patch(
            "boto3.client"
        ) as mock_boto:
            # Configure: aggregator returns empty list (no articles)
            # .fetch is a coroutine driven by anyio.run — an AsyncMock,
            # not a plain return_value, or main() awaits a MagicMock.
            mock_agg_cls.return_value.fetch = AsyncMock(return_value=[])
            mock_aaw.return_value = (
                "data/news_aggregates/2026-05-17.parquet",
                _empty_df(),
            )
            mock_rag_ingest.return_value = {
                "n_articles_input": 0,
                "n_documents_attempted": 0,
                "n_documents_skipped_exists": 0,
                "n_documents_skipped_empty_text": 0,
                "n_documents_ingested": 0,
                "n_failures": 0,
            }

            monkeypatch.setattr(
                sys, "argv",
                ["run_news_pipeline", "--tickers", "AAPL,MSFT",
                 "--aggregate-date", "2026-05-17"],
            )
            rc = run_news_pipeline.main()
        assert rc == 0
        # Aggregator was constructed with 3 free-tier adapters
        assert mock_agg_cls.called
        # Parquet writer called
        assert mock_aaw.called
        # RAG ingest called
        assert mock_rag_ingest.called

    def test_dry_run_skips_writes(self, monkeypatch):
        from rag.pipelines import run_news_pipeline

        with patch.object(
            run_news_pipeline, "_run_nlp",
            return_value=_empty_nlp_output(),
        ), patch(
            "rag.pipelines.run_news_pipeline._load_ticker_name_map",
            return_value={},
        ), patch(
            "collectors.news_aggregator_async.AsyncNewsAggregator"
        ) as mock_agg_cls, patch(
            "data.derived.news_aggregates.aggregate_and_write"
        ) as mock_aaw, patch(
            "rag.pipelines.ingest_news.ingest_articles"
        ) as mock_rag_ingest:
            mock_agg_cls.return_value.fetch = AsyncMock(return_value=[])
            monkeypatch.setattr(
                sys, "argv",
                ["run_news_pipeline", "--tickers", "AAPL", "--dry-run"],
            )
            run_news_pipeline.main()
        # Dry-run skips both the parquet write AND the RAG ingest
        assert not mock_aaw.called
        assert not mock_rag_ingest.called

    def test_skip_rag_runs_aggregates_but_not_rag(self, monkeypatch):
        from rag.pipelines import run_news_pipeline

        with patch.object(
            run_news_pipeline, "_run_nlp",
            return_value=_empty_nlp_output(),
        ), patch(
            "rag.pipelines.run_news_pipeline._load_ticker_name_map",
            return_value={},
        ), patch(
            "collectors.news_aggregator_async.AsyncNewsAggregator"
        ) as mock_agg_cls, patch(
            "data.derived.news_aggregates.aggregate_and_write"
        ) as mock_aaw, patch(
            "rag.pipelines.ingest_news.ingest_articles"
        ) as mock_rag_ingest, patch("boto3.client"):
            mock_agg_cls.return_value.fetch = AsyncMock(return_value=[])
            mock_aaw.return_value = (
                "data/news_aggregates/x.parquet", _empty_df(),
            )
            monkeypatch.setattr(
                sys, "argv",
                ["run_news_pipeline", "--tickers", "AAPL", "--skip-rag"],
            )
            run_news_pipeline.main()
        assert mock_aaw.called
        assert not mock_rag_ingest.called

    def test_empty_tickers_returns_nonzero(self, monkeypatch):
        from rag.pipelines import run_news_pipeline

        with patch(
            "rag.pipelines._rag_scope.load_rag_scope_tickers",
            return_value=[],
        ):
            monkeypatch.setattr(
                sys, "argv",
                ["run_news_pipeline", "--from-signals"],
            )
            rc = run_news_pipeline.main()
        assert rc == 1

    def test_required_args_mutually_exclusive(self, monkeypatch, capsys):
        from rag.pipelines import run_news_pipeline

        monkeypatch.setattr(
            sys, "argv",
            ["run_news_pipeline"],  # neither --tickers nor --from-signals
        )
        with pytest.raises(SystemExit):
            run_news_pipeline.main()


# ── run_analyst_pipeline CLI ───────────────────────────────────────────


class TestRunAnalystPipelineCli:
    def test_explicit_tickers_path(self, monkeypatch):
        from rag.pipelines import run_analyst_pipeline

        with patch(
            "data.snapshotter.analyst_daily.snapshot_universe",
            return_value={
                "n_tickers": 1, "n_documents_written": 1,
                "n_source_calls_attempted": 2,
                "n_source_calls_succeeded": 2,
                "n_tickers_with_zero_coverage": 0,
            },
        ) as mock_snap, patch(
            "data.derived.analyst_revisions.compute_and_write_revisions",
            return_value=("data/analyst_revisions/2026-05-17.parquet", []),
        ) as mock_rev, patch("boto3.client"):
            monkeypatch.setattr(
                sys, "argv",
                ["run_analyst_pipeline", "--tickers", "AAPL",
                 "--snapshot-date", "2026-05-17"],
            )
            rc = run_analyst_pipeline.main()
        assert rc == 0
        assert mock_snap.called
        assert mock_rev.called

    def test_skip_revisions_runs_snapshot_only(self, monkeypatch):
        from rag.pipelines import run_analyst_pipeline

        with patch(
            "data.snapshotter.analyst_daily.snapshot_universe",
            return_value={
                "n_tickers": 1, "n_documents_written": 1,
                "n_source_calls_attempted": 2,
                "n_source_calls_succeeded": 2,
                "n_tickers_with_zero_coverage": 0,
            },
        ) as mock_snap, patch(
            "data.derived.analyst_revisions.compute_and_write_revisions",
        ) as mock_rev, patch("boto3.client"):
            monkeypatch.setattr(
                sys, "argv",
                ["run_analyst_pipeline", "--tickers", "AAPL",
                 "--skip-revisions"],
            )
            rc = run_analyst_pipeline.main()
        assert rc == 0
        assert mock_snap.called
        assert not mock_rev.called

    def test_dry_run_skips_revisions(self, monkeypatch):
        from rag.pipelines import run_analyst_pipeline

        with patch(
            "data.snapshotter.analyst_daily.snapshot_universe",
            return_value={
                "n_tickers": 1, "n_documents_written": 1,
                "n_source_calls_attempted": 2,
                "n_source_calls_succeeded": 2,
                "n_tickers_with_zero_coverage": 0,
            },
        ) as mock_snap, patch(
            "data.derived.analyst_revisions.compute_and_write_revisions",
        ) as mock_rev, patch("boto3.client"):
            monkeypatch.setattr(
                sys, "argv",
                ["run_analyst_pipeline", "--tickers", "AAPL", "--dry-run"],
            )
            rc = run_analyst_pipeline.main()
        assert rc == 0
        # Snapshot called with dry_run=True (no S3 write)
        assert mock_snap.call_args.kwargs.get("dry_run") is True
        # Revisions skipped under --dry-run
        assert not mock_rev.called

    def test_empty_tickers_returns_nonzero(self, monkeypatch):
        from rag.pipelines import run_analyst_pipeline

        with patch(
            "rag.pipelines._rag_scope.load_rag_scope_tickers",
            return_value=[],
        ):
            monkeypatch.setattr(
                sys, "argv",
                ["run_analyst_pipeline", "--from-signals"],
            )
            rc = run_analyst_pipeline.main()
        assert rc == 1


# ── ingest_form4 --from-signals integration ────────────────────────────


class TestIngestForm4FromSignals:
    def test_from_signals_loads_tickers_then_runs(self, monkeypatch):
        """The --from-signals flag now wraps the shared helper. Just
        verify the integration shape — underlying ingest_for_tickers
        is covered by test_ingest_form4."""
        from rag.pipelines import ingest_form4

        with patch(
            "rag.pipelines._rag_scope.load_rag_scope_tickers",
            return_value=["AAPL", "MSFT"],
        ), patch.object(
            ingest_form4, "ingest_for_tickers",
            return_value={
                "n_tickers": 2, "n_filings_discovered": 0,
                "n_filings_downloaded": 0, "n_transactions_parsed": 0,
                "n_parquet_writes": 0, "n_failures": 0,
            },
        ) as mock_ingest, patch("boto3.client"):
            monkeypatch.setattr(
                sys, "argv",
                ["ingest_form4", "--from-signals"],
            )
            ingest_form4.main()
        assert mock_ingest.called
        assert mock_ingest.call_args.args[0] == ["AAPL", "MSFT"]


# ── Helpers ────────────────────────────────────────────────────────────


def _empty_nlp_output():
    from collectors.nlp.pipeline import NewsNLPOutput
    return NewsNLPOutput()


def _empty_df():
    import pandas as pd
    return pd.DataFrame()
