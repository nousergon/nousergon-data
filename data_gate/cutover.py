"""The instant the old pipelines stopped collecting data, as ONE committed fact.

``data_gate/evidence.py::read_parity`` stops refreshing ``data.cutover_ready.parity``
after it: once the old pipelines no longer write the compared keys, a report compares
the collector with itself, so the clause is FROZEN at the last report dated on or
before this trading day. The value is the start of the merge window of that evening;
no old run could start inside the window.
"""

from __future__ import annotations

import datetime as dt
from zoneinfo import ZoneInfo

__all__ = [
    "CUTOVER_STATUS",
    "CUTOVER_UTC",
    "cutover_instant",
    "cutover_trading_day",
]

#: The start of the planned merge window, Mon 2026-09-28 18:30 America/New_York
#: (EDT, UTC-4). See the module docstring before editing.
CUTOVER_UTC = "2026-09-28T22:30:00Z"

#: "planned": the start of the declared merge window, correct for any merge
#: inside it (module docstring).
CUTOVER_STATUS = "planned"


_ET = ZoneInfo("America/New_York")


def cutover_instant(value: str = CUTOVER_UTC) -> dt.datetime:
    """``value`` as an aware UTC datetime. RAISES on anything unparseable."""
    parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError(f"cutover instant {value!r} carries no offset; it must be UTC")
    return parsed.astimezone(dt.timezone.utc)


def cutover_trading_day(value: str = CUTOVER_UTC) -> dt.date:
    """The America/New_York date the cutover happened on.

    A parity report is filed under the trading day it compares, and the shadow
    runs for that day compare against v1 output written BEFORE the evening
    cutover, so a report dated on or before this day is pre-cutover evidence and
    one dated after it is not.
    """
    return cutover_instant(value).astimezone(_ET).date()
