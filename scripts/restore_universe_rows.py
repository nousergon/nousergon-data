#!/usr/bin/env python3
"""scripts/restore_universe_rows.py — put dated rows lost to a full-history
rewrite back into an ArcticDB ``universe`` symbol, from a prior version.

Origin: alpha-engine-config-I14939 (SEV1 data loss, nous-ergon-ops-I2674).
The 2026-11-28 weekly rewrote ``universe/SNDK`` v1014 -> v1015 and dropped the
2026-11-20, 11-23, 11-24 and 11-25 rows. The daily heal restored 11-25 only.

Selects the rows for ``--dates`` from ``--from-version``, keeps only those the
head version lacks, aligns them to the head's columns and dtypes, and inserts
them with ``lib.update`` (an interior insert; existing rows are not touched).
It then READS BACK and asserts: every restored date is present, each restored
Close equals the source version's, the row count grew by exactly the number
restored, and every pre-existing row's Close is unchanged. Any failed assert
exits non-zero.

DRY-RUN IS THE DEFAULT and is read-only. ``--apply`` performs the write.
RUN IN-REGION (AGENTS.md: ArcticDB production writes never run from the
laptop; the bucket policy denies them there).

    python -m scripts.restore_universe_rows --symbol SNDK --from-version 1014 \
        --dates 2026-11-20,2026-11-23,2026-11-24            # dry run
    python -m scripts.restore_universe_rows --symbol SNDK --from-version 1014 \
        --dates 2026-11-20,2026-11-23,2026-11-24 --apply     # the write

Idempotent: a second run finds nothing missing and writes nothing.
"""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import date
from typing import cast

from store.arctic_store import DEFAULT_BUCKET, get_universe_lib
from store.lib_protocol import RowLib
from store.row_ops import column_floats, index_days, take_rows_like

log = logging.getLogger("restore_universe_rows")


def _parse_dates(dates: list[str]) -> list[date]:
    return sorted({date.fromisoformat(d) for d in dates})


def restore(
    lib: RowLib, symbol: str, from_version: int, dates: list[str], apply: bool
) -> dict[str, object]:
    """Restore ``dates`` of ``symbol`` from ``from_version``; returns a summary.

    Raises ``RuntimeError`` on a source that lacks a requested date, or on any
    read-back assertion failing.
    """
    wanted = _parse_dates(dates)
    source = lib.read(symbol, as_of=from_version).data
    head = lib.read(symbol).data
    src_days, head_days = index_days(source), index_days(head)

    absent_in_source = [d.isoformat() for d in wanted if d not in set(src_days)]
    if absent_in_source:
        raise RuntimeError(
            f"{symbol} version {from_version} has no row for {absent_in_source}; nothing written."
        )
    to_restore = [d for d in wanted if d not in set(head_days)]
    summary: dict[str, object] = {
        "symbol": symbol,
        "from_version": from_version,
        "requested": [d.isoformat() for d in wanted],
        "already_present": [d.isoformat() for d in wanted if d in set(head_days)],
        "to_restore": [d.isoformat() for d in to_restore],
        "applied": False,
    }
    if not to_restore:
        log.info("%s: every requested date is already present — nothing to do.", symbol)
        return summary

    positions = [i for i, d in enumerate(src_days) if d in set(to_restore)]
    rows = take_rows_like(source, head, positions)
    log.info("%s: restoring %s from v%s (%d rows).", symbol, summary["to_restore"], from_version, len(positions))
    if not apply:
        log.info("DRY RUN — no write. Re-run with --apply.")
        return summary

    lib.update(symbol, rows)

    after = lib.read(symbol).data
    after_days = index_days(after)
    after_close, src_close = column_floats(after, "Close"), column_floats(source, "Close")
    head_close = column_floats(head, "Close")
    problems: list[str] = []
    for d in to_restore:
        if d not in after_days:
            problems.append(f"{d.isoformat()} missing after write")
            continue
        got, want = after_close[after_days.index(d)], src_close[src_days.index(d)]
        if got != want:
            problems.append(f"{d.isoformat()} Close {got} != source {want}")
    if len(after_days) != len(head_days) + len(to_restore):
        problems.append(f"row count {len(after_days)} != {len(head_days)} + {len(to_restore)}")
    prior = [c for c, d in zip(after_close, after_days, strict=True) if d in set(head_days)]
    if prior != head_close:
        problems.append("a pre-existing row's Close changed")
    if problems:
        raise RuntimeError(f"{symbol} read-back FAILED: {problems}")
    summary["applied"] = True
    log.info("%s: read-back OK (%d rows now).", symbol, len(after_days))
    return summary


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=(__doc__ or '').splitlines()[0])
    ap.add_argument("--symbol", required=True)
    ap.add_argument("--from-version", type=int, required=True)
    ap.add_argument("--dates", required=True, help="comma-separated YYYY-MM-DD")
    ap.add_argument("--bucket", default=DEFAULT_BUCKET)
    ap.add_argument("--apply", action="store_true", help="perform the write (default: dry run)")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")


    try:
        summary = restore(
            cast(RowLib, get_universe_lib(args.bucket)),
            args.symbol,
            args.from_version,
            [d.strip() for d in args.dates.split(",") if d.strip()],
            args.apply,
        )
    except RuntimeError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    print(summary)
    return 0


if __name__ == "__main__":
    sys.exit(main())
