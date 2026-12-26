"""The Morning Signal digest must not depend on the optional RAG corpus ingest.

Failure this prevents (nousergon/strategy#257): daily-news wrote the podcast
digest LAST, after the RAG ingest, inside one ``TimeoutStartSec``. A slow or
hanging ingest therefore used up the service limit before the one file the
podcast reads was written, and the episode ran on a stale digest. The digest
now lands as soon as its inputs exist; the ingest runs after it, and neither
its exception nor its being killed mid-run can take the digest away.
"""

from __future__ import annotations

import logging
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from collectors import daily_news


class _ServiceTimeout(BaseException):
    """Stands in for systemd killing the run when ``TimeoutStartSec`` expires.

    A BaseException, so the collector's ``except Exception`` cannot catch it:
    like a SIGKILL, nothing after the point where it fires gets to run.
    """


def _run(ingest_side_effect: BaseException, order: list[str]) -> dict[str, object]:
    agg = MagicMock()
    agg.fetch = AsyncMock(return_value=[])
    agg_df = MagicMock()
    agg_df.__len__ = lambda _self: 3
    art_df = MagicMock()
    art_df.__len__ = lambda _self: 5

    def _write_digest(*_a: object, **_k: object) -> str:
        order.append("digest")
        return "data/news_digest_daily/2026-12-28/digest.json"

    def _ingest(**_k: object) -> dict[str, int]:
        order.append("rag_ingest")
        raise ingest_side_effect

    s3 = MagicMock()
    with (
        patch.object(daily_news, "assemble_universe", return_value=["AAPL", "MSFT"]),
        patch.object(daily_news, "ensure_lm_master_dict"),
        patch.object(daily_news, "_build_aggregator", return_value=agg),
        patch.object(daily_news, "_build_nlp_pipeline"),
        patch("data.derived.news_aggregates.aggregate_and_write",
              return_value=("data/news_aggregates_daily/a.parquet", agg_df)),
        patch("data.derived.news_articles.articles_build_and_write",
              return_value=("data/news_articles_daily/a.parquet", art_df)),
        patch("collectors.topic_news.fetch_topics",
              return_value={"macro": [{"title": "m"}], "tech": [{"title": "t"}]}),
        patch("data.derived.news_digest.build_digest",
              return_value={"sections": {"portfolio": [{"t": "p"}], "macro": [{"t": "m"}],
                                         "tech": [{"t": "t"}]}}),
        patch("data.derived.news_digest.write_digest", side_effect=_write_digest),
        patch("rag.pipelines.run_news_pipeline._load_ticker_sector_map", return_value={}),
        patch("rag.pipelines.ingest_news.ingest_articles", side_effect=_ingest),
    ):
        return daily_news.collect(
            "bucket", run_date="2026-12-28", require_digest=True,
            s3_client=s3, run_id="run-test-257",
        )


def test_failing_rag_ingest_cannot_lose_the_podcast_digest(
    caplog: pytest.LogCaptureFixture,
) -> None:
    order: list[str] = []
    with caplog.at_level(logging.INFO, logger=daily_news.logger.name):
        out = _run(RuntimeError("pgvector down"), order)

    assert order == ["digest", "rag_ingest"]
    assert out["status"] == "ok"  # require_digest: the digest is what decides the run
    assert out["digest_status"] == "ok"
    assert out["digest_key"] == "data/news_digest_daily/2026-12-28/digest.json"
    assert out["rag_status"] == "error"
    # The ingest failure is an ERROR, not a swallowed warning.
    rag_errors = [r for r in caplog.records
                  if r.levelno == logging.ERROR and "RAG corpus ingest FAILED" in r.getMessage()]
    assert len(rag_errors) == 1
    # One structured line records the digest write: key, outcome, run id.
    digest_lines = [r.getMessage() for r in caplog.records if "event=digest_write" in r.getMessage()]
    assert len(digest_lines) == 1
    assert "outcome=ok" in digest_lines[0]
    assert "run_id=run-test-257" in digest_lines[0]
    assert "key=s3://bucket/data/news_digest_daily/2026-12-28/digest.json" in digest_lines[0]


def test_rag_ingest_killed_by_the_service_time_limit_leaves_the_digest_written() -> None:
    order: list[str] = []
    with pytest.raises(_ServiceTimeout):
        _ = _run(_ServiceTimeout(), order)

    # The run died inside the ingest; the digest had already landed before it.
    assert order == ["digest", "rag_ingest"]
