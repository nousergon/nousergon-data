"""Structural type for the slice of an ArcticDB library that row-level guards use.

``arcticdb`` publishes incomplete stubs, so a library handle is partly Unknown
under strict typing. The row-loss guard (alpha-engine-config-I14939) and the
restore script need only these calls; callers ``cast`` the real handle to this.
"""

from __future__ import annotations

from typing import Protocol

import pandas as pd  # pyright: ignore[reportMissingTypeStubs] -- pandas ships no typing metadata


class VersionedFrame(Protocol):
    """The ``VersionedItem`` returned by ``lib.read``: only ``.data`` is used."""

    data: pd.DataFrame


class RowLib(Protocol):
    """``read`` (optionally at a prior version / column subset), ``update``,
    ``has_symbol`` and ``list_symbols``."""

    def read(
        self, symbol: str, as_of: int | None = None, columns: list[str] | None = None
    ) -> VersionedFrame: ...

    def tail(self, symbol: str, n: int = 5) -> VersionedFrame: ...

    def write(self, symbol: str, data: pd.Series | pd.DataFrame) -> object: ...

    def update(self, symbol: str, data: pd.DataFrame) -> object: ...

    def has_symbol(self, symbol: str) -> bool: ...

    def list_symbols(self) -> list[str]: ...
