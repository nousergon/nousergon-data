"""Keep the account's value for each trading day after the end-of-day file.

The performance tracker takes its values from ``trades/eod_pnl.csv``. For each later session this program works the
value out from the v2 ledger's reconciliation (the broker's cash, accrued interest and positions at that session's own
closes) and keeps it once, at ``ops/perf/nav/{day}.json``. A kept value is never worked out again, because the close
history is adjusted for later dividends. It is kept with the cash and shares it came from, so a record that is
corrected later never pairs with it. The first session that can't be valued ends the run: nothing is guessed or
skipped, and the next run tries it again. The sessions come from the exchange's calendar, because a price history
can lack one.

It reads what the trader and the collector wrote, and writes only its own prefix. This repository's run logs are
public: counts, days and error types only, never an amount or a holding's symbol.
"""

from __future__ import annotations

import csv
import io
import json
import logging
import math
from collections.abc import Mapping
from datetime import UTC, date, datetime
from typing import Any

from krepis.trading_calendar import last_closed_trading_day, next_trading_day, previous_trading_day

from data.derived import perf_tracker as pt

logger = logging.getLogger(__name__)

PREFIX = f"{pt.OUTPUT_PREFIX}nav/"
SCHEMA_VERSION = "perf_nav.v1"
BASIS = "v2_ledger"
#: Valued after the close history may have been adjusted, so a window with it is an estimate.
BASIS_LATE = "v2_ledger_late"


def key(day: date) -> str:
    return f"{PREFIX}{day.isoformat()}.json"


def kept_days(s3: Any, bucket: str) -> set[date]:
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=PREFIX)
    keys = [obj["Key"] for page in pages for obj in page.get("Contents") or ()]
    try:
        return {date.fromisoformat(name.removeprefix(PREFIX).removesuffix(".json")) for name in keys}
    except ValueError:
        raise pt.PerfInputError(f"a key under {PREFIX} names no day") from None


def value(
    recon: Mapping[str, Any], led: pt.LedgerDay, closes: Mapping[str, Mapping[date, float]], day: date
) -> float | None:
    """The account's value in dollars. A holding needs that session's own close."""
    interest = recon.get("broker_accrued_interest_cents")
    if type(interest) is not int:
        return None
    total = (led.broker_cash_cents + interest) / 100
    for symbol, shares in led.broker_positions:
        close = closes[symbol].get(day)
        if close is None:
            return None
        total += shares * close
    return total if math.isfinite(total) and total > 0 else None


def _closes(s3: Any, bucket: str, symbol: str) -> dict[date, float]:
    try:
        raw = pt._get(s3, bucket, pt.CLOSE_HISTORY_KEY.format(symbol=symbol))
        return pt.parse_close_history(json.loads(raw))
    except Exception as e:  # noqa: BLE001 - every failure means "no close"; the symbol is private
        logger.warning("a holding's close history is unavailable: %s", type(e).__name__)
        return {}


def file_end(text: str) -> date:
    """The last day the end-of-day file names, also where the tracker can't use that day's row."""
    pt.parse_nav_csv(text)  # the same refusal of a file that isn't one
    days = []
    for row in csv.DictReader(io.StringIO(text)):
        try:
            days.append(date.fromisoformat((row.get("date") or "").strip()[:10]))
        except ValueError:
            raise pt.PerfInputError(f"{pt.NAV_KEY} has a row without a day") from None
    return max(days)


def keep_new_days(s3: Any, bucket: str, *, now: datetime, dry_run: bool = False) -> int:
    """Value and keep each closed session after the file that isn't kept yet. Returns how many."""
    kept = kept_days(s3, bucket)
    newest = last_closed_trading_day(now)
    on_time = (previous_trading_day(newest), newest)
    closes: dict[str, dict[date, float]] = {}
    count = 0
    day = file_end(pt._get(s3, bucket, pt.NAV_KEY).decode())
    while (day := next_trading_day(day)) <= newest:
        if day in kept:
            continue
        where = {"tenant": pt.V2_LEDGER_TENANT, "day": day.isoformat()}
        recon = pt._get_optional_json(s3, pt.V2_LEDGER_BUCKET, pt.V2_RECONCILIATION_KEY.format(**where))
        led = pt.parse_v2_ledger_day(day, recon, None)
        for symbol, _ in led.broker_positions if led else ():
            if symbol not in closes:
                closes[symbol] = _closes(s3, bucket, symbol)
        nav = value(recon, led, closes, day) if recon is not None and led else None
        if led is None or nav is None:
            logger.warning("perf_nav stopped at %s: its reconciliation or a close is unavailable", day)
            break
        if not dry_run:
            _keep(s3, bucket, key(day), {
                "schema_version": SCHEMA_VERSION, "day": day.isoformat(), "nav": nav,
                "nav_basis": BASIS if day in on_time else BASIS_LATE,
                "cash_cents": led.broker_cash_cents, "shares": dict(led.broker_positions),
                "generated_utc": now.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
            })
        count += 1
    logger.info("perf_nav kept=%d new=%d dry_run=%s", len(kept), count, dry_run)
    return count


def _keep(s3: Any, bucket: str, where: str, doc: Mapping[str, Any]) -> None:
    try:
        pt._put(s3, bucket, where, pt.encode(doc), IfNoneMatch="*")
    except Exception as e:
        code = (getattr(e, "response", None) or {}).get("Error", {}).get("Code")
        if code != "PreconditionFailed":  # that one says a run beside this one kept the day first; its value stands
            raise pt.PerfInputError(f"cannot keep {where}: {type(e).__name__}") from None
