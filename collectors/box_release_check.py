"""Check an installed release before its jobs start: ``python -I -m collectors.box_release_check UNIT``.

UNIT is the ``daily-news.service`` file that will run. The deployer runs this as a throwaway user before
it activates a release, and CI runs it on every wheel. It calls no vendor and no AWS. It fails when:

* a module of either job does not import. Both jobs import some of theirs late, inside handlers that only
  log, so a missing package would otherwise lose data without a failed run;
* the unit's time limit is not the one the fetch budgets need, or an adapter does not hold its budget.

It prints the commit the release was built from, which every run record needs.
"""

from __future__ import annotations

import importlib
import re
import sys
from pathlib import Path

import run_units
from collectors import daily_news
from collectors.news_sources.fetch_budget import (
    DAILY_NEWS_MAX_FETCH_SECONDS,
    POLYGON_SECONDS_PER_TICKER,
    daily_news_timeout_start_seconds,
)
from data_gate.descriptors import load_units
from polygon_client import PolygonClient
from rag.pipelines import run_news_pipeline

LATE_IMPORTS = (
    "collectors.metron_market_data",
    "collectors.nlp.pipeline",
    "collectors.nlp.rule_based_event_extraction",
    "collectors.topic_news",
    "collectors.yahoo_session",
    "contracts.pit",
    "data.derived.news_aggregates",
    "data.derived.news_articles",
    "data.derived.news_digest",
    "features.feature_engineer",
    "nousergon_lib.rag.db",
    "rag.pipelines._watermarks",
    "rag.pipelines.ingest_news",
    "shadow.pinned_inputs",
    "voyageai",
    "yfinance",
)


def check_budget(unit: Path) -> None:
    """Refuse whatever would let the news run be stopped before it has written its digest."""
    limits = re.findall(r"^TimeoutStartSec=(.*)$", unit.read_text(encoding="utf-8"), re.MULTILINE)
    needed = str(daily_news_timeout_start_seconds())
    if limits != [needed]:
        raise SystemExit(f"{unit.name} has TimeoutStartSec={limits}, the fetch budgets need {needed}")

    # As the job builds them. The company names are the constructor's one network read.
    run_news_pipeline._load_ticker_name_map = dict  # pyright: ignore[reportPrivateUsage] -- see above
    aggregator = daily_news._build_aggregator()  # pyright: ignore[reportPrivateUsage] -- the job's own
    sources = aggregator._sources  # pyright: ignore[reportPrivateUsage] -- has no public reader
    budgets = {source.name: getattr(source, "_max_fetch_seconds", None) for source in sources}
    for name in ("polygon", "gdelt"):
        if budgets.get(name) != DAILY_NEWS_MAX_FETCH_SECONDS:
            raise SystemExit(f"{name} stops after {budgets.get(name)} s, not {DAILY_NEWS_MAX_FETCH_SECONDS}")
    rate = PolygonClient(api_key="unused")._calls_per_min  # pyright: ignore[reportPrivateUsage] -- as above
    if 60 / rate > POLYGON_SECONDS_PER_TICKER:
        raise SystemExit(f"the Polygon client makes {rate} calls a minute, fewer than the budgets assume")


def main() -> None:
    for name in LATE_IMPORTS:
        _ = importlib.import_module(name)
    _ = load_units()
    check_budget(Path(sys.argv[1]))
    print(run_units.running_sha())


if __name__ == "__main__":
    main()
