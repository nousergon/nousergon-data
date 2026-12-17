"""Remaining yfinance call sites run under the yf_quiet chokepoint (#732).

Every remaining low-risk yfinance caller routes through
``nousergon_lib.yfinance_quiet``: functions that fetch are decorated with
``yf_quiet`` so the per-ticker fetch runs with yfinance's noisy loggers
demoted.
"""

from __future__ import annotations

import ast
import logging
import sys
import types
from pathlib import Path

import pandas as pd
import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]


def _function_node(path: Path, name: str) -> ast.FunctionDef | ast.AsyncFunctionDef:
    """The first function definition named ``name`` in ``path``."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == name:
            return node
    raise AssertionError(f"{name} not found in {path}")


def _is_chokepoint_decorated(path: Path, name: str) -> bool:
    """True when ``name`` is decorated with ``yf_quiet``."""
    node = _function_node(path, name)
    return any(
        (isinstance(decorator, ast.Name) and decorator.id == "yf_quiet")
        or (isinstance(decorator, ast.Attribute) and decorator.attr == "yf_quiet")
        for decorator in node.decorator_list
    )


def test_alternative_fetchers_are_chokepointed() -> None:
    path = REPO_ROOT / "collectors" / "alternative.py"
    assert _is_chokepoint_decorated(path, "_fetch_revisions")
    assert _is_chokepoint_decorated(path, "_fetch_options")


def test_backfill_download_is_chokepointed() -> None:
    path = REPO_ROOT / "builders" / "backfill_delisted_history.py"
    assert _is_chokepoint_decorated(path, "_yf_download")


def test_migrate_frame_is_chokepointed() -> None:
    path = REPO_ROOT / "builders" / "migrate_universe_crsp_basis.py"
    assert _is_chokepoint_decorated(path, "_yfinance_frame")


def test_migration_0001_etf_fetch_is_chokepointed() -> None:
    path = REPO_ROOT / "migrations" / "0001_add_sub_sector_features.py"
    assert _is_chokepoint_decorated(path, "fetch_etf_close_history")


def test_backfill_download_demotes_yfinance_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from builders import backfill_delisted_history

    observed: dict[str, bool] = {}

    def download(*args: object, **kwargs: object) -> pd.DataFrame:
        observed["error_enabled"] = logging.getLogger("yfinance").isEnabledFor(
            logging.ERROR
        )
        return pd.DataFrame()

    fake_yfinance = types.SimpleNamespace(download=download)
    monkeypatch.setitem(sys.modules, "yfinance", fake_yfinance)

    backfill_delisted_history._yf_download("AAPL", "2024-01-01", "2024-01-02")

    assert observed["error_enabled"] is False
