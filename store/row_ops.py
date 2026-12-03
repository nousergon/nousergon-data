"""Pandas-boundary helpers for the row-loss guard (alpha-engine-config-I14939).

pandas ships no stubs in CI, so every attribute read off a frame is partly
Unknown under strict typing. The guard, the daily-heal detector and the restore
script do their logic on stdlib ``date`` values and call pandas only here, so the
rule-scoped ignores live in one place instead of through each caller.
"""

from __future__ import annotations

from datetime import date, datetime
from typing import cast

import pandas as pd  # pyright: ignore[reportMissingTypeStubs] -- pandas ships no typing metadata


def index_days(frame: pd.DataFrame) -> list[date]:
    """The frame's index as tz-naive calendar dates, in index order."""
    days: list[date] = []
    for raw in cast("list[datetime]", list(frame.index)):
        ts = pd.Timestamp(raw)
        if ts.tzinfo is not None:
            ts = ts.tz_convert("UTC").tz_localize(None)
        days.append(cast(date, ts.date()))
    return days


def column_floats(frame: pd.DataFrame, column: str) -> list[float]:
    """One column as plain floats, in row order."""
    values = frame[column].to_numpy(dtype=float).tolist()  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType] -- Series.to_numpy is partly unknown
    return [float(v) for v in cast("list[float]", values)]


def take_rows_like(source: pd.DataFrame, head: pd.DataFrame, positions: list[int]) -> pd.DataFrame:
    """``source`` rows at ``positions``, aligned to ``head``'s columns and dtypes."""
    rows = source.iloc[positions].copy()  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType] -- DataFrame.copy is untyped
    rows = rows.reindex(columns=head.columns)  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType] -- reindex is untyped
    for col in cast("list[str]", list(head.columns)):
        rows[col] = rows[col].astype(head[col].dtype)  # pyright: ignore[reportUnknownMemberType] -- astype/dtype are untyped
    return cast(pd.DataFrame, rows)
