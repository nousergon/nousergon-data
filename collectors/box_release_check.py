"""Check an installed release before its jobs start: ``python -I -m collectors.box_release_check UNIT``.

UNIT is the ``daily-news.service`` file that will run. The deployer runs this as a throwaway user before
it activates a release, and CI runs it on every wheel. It calls no vendor and no AWS. It fails when:

* anything that either job can import is missing. Both import much of it late, inside handlers that only
  log, so a missing package would otherwise lose data without a failed run;
* the unit's time limit is not the one the fetch budgets need, or an adapter does not hold its budget.

It prints the commit the release was built from, which every run record needs.
"""

from __future__ import annotations

import ast
import importlib
import importlib.util
import sys
from collections.abc import Iterator
from importlib.metadata import packages_distributions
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

# The two jobs, and what pandas loads by name to write parquet.
ROOTS = ("collectors.daily_news", "collectors.metron_market_data", "pyarrow.parquet")
# Whose source is read for further imports. Any other package only has to import.
OURS = {"nousergon-data", "nousergon-lib", "krepis"}
# Left out of the extra `box` on purpose.
ABSENT = {
    "arcticdb": "collectors.macro reads prices from it for the weekly run; the two jobs do not",
    "dotenv": "nousergon_lib.rag reads a .env file only where it is installed",
    "sentence_transformers": "for ranking search results; the news job only stores documents",
}


def imports_in(source: str) -> Iterator[ast.Import | ast.ImportFrom]:
    """Every import statement at any depth, except those that only a type checker reads."""
    nodes: list[ast.AST] = [ast.parse(source)]
    while nodes:
        node = nodes.pop()
        if isinstance(node, ast.If) and "TYPE_CHECKING" in ast.unparse(node.test):
            continue
        if isinstance(node, ast.Import | ast.ImportFrom):
            yield node
        nodes.extend(ast.iter_child_nodes(node))


def import_everything(roots: tuple[str, ...]) -> None:
    """Import all that the roots can reach through our own packages, as the import statements would."""
    ours = {name for name, owners in packages_distributions().items() if OURS & set(owners)}
    waiting, done = list(roots), set(ABSENT)
    while waiting:
        name = waiting.pop()
        top = name.partition(".")[0]
        if name in done or top in ABSENT:
            continue
        done.add(name)
        module = importlib.import_module(name)
        if top not in ours or not module.__file__:
            continue
        for node in imports_in(Path(module.__file__).read_text(encoding="utf-8")):
            if isinstance(node, ast.Import):
                waiting += [alias.name for alias in node.names]
                continue
            source = importlib.util.resolve_name("." * node.level + (node.module or ""), module.__package__)
            waiting += [source]
            if source.partition(".")[0] not in ABSENT:
                parent = importlib.import_module(source)
                waiting += [f"{source}.{a.name}" for a in node.names if a.name != "*" and not hasattr(parent, a.name)]


def time_limits(unit: str) -> Iterator[tuple[str, str]]:
    """Every setting of [Service] that can stop a run early, read as systemd reads the file (systemd.syntax)."""
    lines = [line for line in unit.splitlines() if not line.lstrip().startswith(("#", ";"))]
    section = ""
    for line in "\n".join(lines).replace("\\\n", " ").splitlines():
        if line.strip().startswith("["):
            section = line.strip()
        key, _, value = (part.strip() for part in line.partition("="))
        if section == "[Service]" and key in ("TimeoutStartSec", "TimeoutSec", "RuntimeMaxSec"):
            yield key, value


def check_budget(unit: Path) -> None:
    """Refuse whatever would let the news run be stopped before it has written its digest."""
    needed = [("TimeoutStartSec", str(daily_news_timeout_start_seconds()))]
    if (limits := list(time_limits(unit.read_text(encoding="utf-8")))) != needed:
        raise SystemExit(f"{unit.name} has the time limits {limits}, the fetch budgets need {needed}")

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
    import_everything(ROOTS)
    _ = load_units()
    check_budget(Path(sys.argv[1]))
    print(run_units.running_sha())


if __name__ == "__main__":
    main()
