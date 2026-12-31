"""Keep the account's value of the newest closed session.

The performance tracker takes its values from ``trades/eod_pnl.csv``. For a session that file lacks, this program
works the value out from the v2 ledger's reconciliation (the broker's cash, accrued interest and positions at that
session's own closes) and keeps it once, at ``ops/perf/nav/{day}.json``, with the cash and shares it came from.

Only the newest closed session is valued, and a kept value never changes. The close history is restated for later
splits and dividends, so an older session's shares and closes may no longer belong together. A session that no run
could value while it was the newest stays without a value, and the tracker names it.

It writes only its own prefix. This repository's run logs are public: days and error types only, never an amount or
a holding's symbol.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import logging
import math
import sys
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime
from typing import cast

import boto3  # pyright: ignore[reportMissingTypeStubs]
from botocore.exceptions import ClientError  # pyright: ignore[reportMissingTypeStubs]
from krepis.trading_calendar import last_closed_trading_day

from data.derived import perf_tracker as pt

logger = logging.getLogger(__name__)

PREFIX = f"{pt.OUTPUT_PREFIX}nav/"
SCHEMA_VERSION = "perf_nav.v1"
BASIS = "v2_ledger"


def key(day: date) -> str:
    return f"{PREFIX}{day.isoformat()}.json"


def _code(error: Exception) -> str:
    """The store's own error code, empty for any other failure."""
    if not isinstance(error, ClientError):
        return ""
    return cast(Mapping[str, Mapping[str, str]], error.response).get("Error", {}).get("Code", "")


def _read(s3: pt.Store, bucket: str, where: str) -> bytes | None:
    """An object's body, or ``None`` when it isn't there. Any other failure ends the run."""
    try:
        return s3.get_object(Bucket=bucket, Key=where)["Body"].read()
    except ClientError as e:
        if _code(e) == "NoSuchKey":
            return None
        raise


def _record(s3: pt.Store, bucket: str, where: str, what: str) -> Mapping[str, object]:
    """A JSON object, empty when it is absent or isn't one."""
    try:
        doc = cast(object, json.loads(_read(s3, bucket, where) or b"{}"))
    except (json.JSONDecodeError, UnicodeDecodeError):
        doc = None
    if not doc or not isinstance(doc, dict):
        logger.warning("%s is absent or unusable", what)
        return {}
    return cast(Mapping[str, object], doc)


def value(s3: pt.Store, bucket: str, recon: Mapping[str, object], held: pt.LedgerDay) -> float | None:
    """The account's value in dollars, or ``None`` when a part of it is unknown."""
    interest = recon.get("broker_accrued_interest_cents")
    if type(interest) is not int:
        return None
    total = (held.broker_cash_cents + interest) / 100
    for symbol, shares in held.broker_positions:
        history = _record(s3, bucket, pt.CLOSE_HISTORY_KEY.format(symbol=symbol), "a holding's close history")
        close = pt.parse_close_history(history).get(held.day)
        if close is None:
            return None
        total += shares * close
    return total if math.isfinite(total) and total > 0 else None


def keep_newest(s3: pt.Store, bucket: str, *, now: datetime, dry_run: bool = False) -> str:
    """Keep the newest closed session's value. Returns what was done, which the log names too."""
    day = last_closed_trading_day(now)
    text = (_read(s3, bucket, pt.NAV_KEY) or b"").decode()
    named = {(row.get("date") or "").strip()[:10] for row in csv.DictReader(io.StringIO(text))}
    if not named:
        raise pt.PerfInputError(f"{pt.NAV_KEY} has no row")
    outcome = ""
    if day.isoformat() in named:
        outcome = "in the file"
    elif _read(s3, bucket, key(day)) is not None:
        outcome = "kept before"
    if not outcome:
        where = {"tenant": pt.V2_LEDGER_TENANT, "day": day.isoformat()}
        recon = _record(s3, pt.V2_LEDGER_BUCKET, pt.V2_RECONCILIATION_KEY.format(**where), "the reconciliation")
        held = pt.parse_v2_ledger_day(day, recon, None)
        nav = value(s3, bucket, recon, held) if held else None
        if held is None or nav is None:
            outcome = "no value"
        elif dry_run:
            outcome = "would keep"
        else:
            outcome = _keep(s3, bucket, key(day), pt.encode({
                "schema_version": SCHEMA_VERSION, "day": day.isoformat(), "nav": nav, "nav_basis": BASIS,
                "cash_cents": held.broker_cash_cents, "shares": dict(held.broker_positions),
                "generated_utc": now.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
            }))
    logger.log(logging.WARNING if outcome == "no value" else logging.INFO, "perf_nav day=%s: %s", day, outcome)
    return outcome


def _keep(s3: pt.Store, bucket: str, where: str, body: bytes) -> str:
    try:
        pt.put(s3, bucket, where, body, IfNoneMatch="*")
    except ClientError as e:
        if _code(e) == "PreconditionFailed":  # a run beside this one was first, and its value stands
            return "kept before"
        raise
    return "kept"


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Keep the account's value of the newest closed session.")
    _ = parser.add_argument("--bucket", required=True)
    _ = parser.add_argument("--dry-run", action="store_true", help="work the value out, write nothing")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

    try:
        s3 = cast(pt.Store, boto3.client("s3"))  # pyright: ignore[reportUnknownMemberType]
        _ = keep_newest(s3, cast(str, args.bucket), now=datetime.now(UTC), dry_run=cast(bool, args.dry_run))
    except Exception as e:
        # The run log is public. No other failure leaves this program, so none can show an account or a holding.
        logger.error("perf_nav failed: %s %s", type(e).__name__, _code(e))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
