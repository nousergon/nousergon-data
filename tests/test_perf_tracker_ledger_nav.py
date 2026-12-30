"""Synthetic broker reconciliations and closes only."""

import io
import json
import unittest
from datetime import UTC, date, datetime
from unittest.mock import patch

from data.derived import perf_tracker as pt


class S3Error(Exception):
    def __init__(self, code):
        self.response = {"Error": {"Code": code}}


class FakeS3:
    def __init__(self, objects):
        self.objects = dict(objects)
        self.puts: list[str] = []

    def get_object(self, Bucket, Key):  # noqa: N803 — boto3's names
        if Key not in self.objects:
            raise S3Error("NoSuchKey")
        return {"Body": io.BytesIO(self.objects[Key])}

    def put_object(self, Bucket, Key, Body, ContentType, IfNoneMatch=None):  # noqa: N803
        if IfNoneMatch == "*" and Key in self.objects:
            raise S3Error("PreconditionFailed")
        self.puts.append(Key)
        self.objects[Key] = Body

    def get_paginator(self, _name):
        objects = self.objects

        class _P:
            def paginate(self, Bucket, Prefix):  # noqa: N803
                yield {"Contents": [{"Key": k} for k in sorted(objects) if k.startswith(Prefix)]}

        return _P()


DAYS = [date(2027, 1, d) for d in range(4, 9)]
FIRST, SECOND, THIRD = DAYS[:3]
NOW = datetime(2027, 1, 9, tzinfo=UTC)
POSITIONS = {"AAA": 2, "BBB": 1}


def reconciliation(day):
    return {
        "schema_version": pt.V2_RECONCILIATION_SCHEMA, "trading_day": day.isoformat(),
        "broker_cash_cents": 100000, "broker_accrued_interest_cents": 0,
        "broker_positions": POSITIONS, "ledger_positions": POSITIONS, "ledger_cash_cents": 100000,
        "breaks": [], "checks": {"roll_forward": {"ties": True}, "completeness": {"missing": []}},
    }


def history(days, price):
    return pt.encode({"closes": [[d.isoformat(), price] for d in reversed(days)]})


def store(days=DAYS[:3]):
    objects = {pt.NAV_KEY: f"date,portfolio_nav,nav_basis\n{FIRST},1000,settled_close\n".encode()}
    for symbol, price in (("SPY", 100), ("QQQ", 200), ("AAA", 50), ("BBB", 200)):
        objects[pt.CLOSE_HISTORY_KEY.format(symbol=symbol)] = history(days, price)
    for day in days[1:]:
        kw = {"tenant": pt.V2_LEDGER_TENANT, "day": day}
        objects[pt.V2_RECONCILIATION_KEY.format(**kw)] = pt.encode(reconciliation(day))
        objects[pt.V2_JOURNAL_KEY.format(**kw)] = pt.encode({
            "schema_version": pt.V2_JOURNAL_SCHEMA, "trading_day": day.isoformat(), "entries": [],
        })
    return FakeS3(objects)


def window(doc, name):
    return next(w for w in doc["windows"] if w["id"] == name)


class TestLedgerNav(unittest.TestCase):
    def test_interest_and_exact_day_holdings(self):
        record = reconciliation(SECOND)
        closes = {"AAA": {SECOND: 50.0}, "BBB": {SECOND: 200.0}}
        self.assertEqual(pt.ledger_nav(record, closes, SECOND), 1300.0)
        record["broker_accrued_interest_cents"] = 2000
        self.assertEqual(pt.ledger_nav(record, closes, SECOND), 1320.0)
        closes["BBB"] = {FIRST: 200.0}
        self.assertIsNone(pt.ledger_nav(record, closes, SECOND))
        record["broker_positions"] = {}
        self.assertEqual(pt.ledger_nav(record, {}, SECOND), 1020.0)

    def test_invalid_reconciliation_does_not_supply_nav(self):
        record = reconciliation(SECOND)
        closes = {"AAA": {SECOND: 50.0}, "BBB": {SECOND: 200.0}}
        for field in record:
            if field.startswith("broker_"):
                self.assertIsNone(pt.ledger_nav({k: v for k, v in record.items() if k != field}, closes, SECOND))
        for bad in ({"trading_day": str(FIRST)}, {"schema_version": "other"}, {"broker_cash_cents": True},
                    {"broker_positions": {"AAA": float("nan")}}):
            self.assertIsNone(pt.ledger_nav(record | bad, closes, SECOND))

    def test_timely_rows_keep_flow_proof_and_fallback_marks(self):
        s3 = store()
        with self.assertLogs(pt.logger, "INFO") as logs:
            doc = pt.load_and_build(s3, "bucket", now=NOW)
        self.assertEqual(doc["inputs"]["nav"]["rows"], 3)
        self.assertEqual(doc["inputs"]["nav"]["nav_basis_latest"], "v2_ledger")
        self.assertEqual(doc["inputs"]["flows"]["v2_ledger"]["flow_free_intervals"], 1)
        cells = window(doc, "day")["cells"]
        self.assertEqual(cells["absolute"]["status"], "ok")
        self.assertIn(f"spy_settled_close_missing:{SECOND}", cells["vs_spy"]["reasons"])
        self.assertIn(pt.REASON_QQQ_BASIS, cells["vs_qqq"]["reasons"])
        self.assertEqual([m for m in logs.output if "csv=" in m],
                         [f"INFO:{pt.__name__}:perf_tracker NAV days csv=1 ledger=2"])
        self.assertNotIn("1300", str(logs.output))

    def test_missing_second_record_or_close_stops_before_third(self):
        s3 = store()
        s3.objects[pt.CLOSE_HISTORY_KEY.format(symbol="BBB")] = history([FIRST, THIRD], 200)
        expected = pt.load_and_build(s3, "bucket", now=NOW)
        self.assertEqual(expected["as_of"], str(FIRST))
        self.assertEqual(s3.puts, [])
        s3 = store()
        del s3.objects[pt.V2_RECONCILIATION_KEY.format(tenant=pt.V2_LEDGER_TENANT, day=SECOND)]
        self.assertEqual(pt.load_and_build(s3, "bucket", now=NOW), expected)
        self.assertEqual(s3.puts, [])

    def test_invalid_spy_close_cannot_hide_a_gap_in_the_calendar(self):
        s3 = store()
        s3.objects[pt.CLOSE_HISTORY_KEY.format(symbol="SPY")] = pt.encode({
            "closes": [[str(FIRST), 100], [str(SECOND), None], [str(THIRD), 100]],
        })
        with self.assertLogs(pt.logger, "WARNING") as logs:
            doc = pt.load_and_build(s3, "bucket", now=NOW)
        self.assertEqual(doc["as_of"], str(FIRST))
        self.assertEqual(s3.puts, [])
        self.assertIn(f"no new NAV from {SECOND} on", str(logs.output))

    def test_adjustment_cannot_change_saved_nav_or_make_it_late(self):
        s3 = store()
        pt.load_and_build(s3, "bucket", now=NOW)
        key = pt.PERF_NAV_KEY.format(day=SECOND)
        self.assertEqual(json.loads(s3.objects[key]), {
            "schema_version": "perf_nav.v1", "day": str(SECOND), "nav": 1300.0,
            "nav_basis": "v2_ledger", "generated_utc": "2027-01-09T00:00:00Z",
            "cash_cents": 100000, "shares": POSITIONS,
        })
        s3.objects[pt.CLOSE_HISTORY_KEY.format(symbol="AAA")] = history(DAYS, 40)
        s3.objects[pt.CLOSE_HISTORY_KEY.format(symbol="SPY")] = history(DAYS, 100)
        s3.puts.clear()
        doc = pt.load_and_build(s3, "bucket", now=NOW, as_of=SECOND)
        self.assertEqual(doc["growth_pct"]["portfolio"][str(SECOND)], 30.0)
        self.assertEqual(doc["inputs"]["nav"]["nav_basis_latest"], "v2_ledger")
        self.assertEqual(s3.puts, [])

    def test_late_base_marks_window_even_with_flow_proof(self):
        s3 = store(DAYS)
        docs = pt.load_and_backfill(s3, "bucket", now=NOW)
        self.assertEqual([d["inputs"]["nav"]["nav_basis_latest"] for d in docs],
                         ["v2_ledger_late"] * 2 + ["v2_ledger"] * 2)
        cell = window(docs[2], "day")["cells"]["absolute"]
        self.assertEqual(cell["status"], "estimated")
        self.assertEqual(cell["reasons"], [f"{pt.REASON_NAV_BASIS}:{THIRD}"])
        self.assertEqual(window(docs[3], "day")["cells"]["absolute"]["status"], "ok")

    def test_lost_input_never_takes_a_kept_day_away(self):
        def without_record(s3):
            del s3.objects[pt.V2_RECONCILIATION_KEY.format(tenant=pt.V2_LEDGER_TENANT, day=SECOND)]

        def spy(closes):
            def change(s3):
                s3.objects[pt.CLOSE_HISTORY_KEY.format(symbol="SPY")] = pt.encode({"closes": closes})
            return change

        def csv_gap(s3):
            s3.objects[pt.NAV_KEY] += f"{THIRD},2000,settled_close\n".encode()

        first, second, third = ([str(d), 100] for d in DAYS[:3])
        for lose in (without_record, csv_gap, spy([first, second]), spy([first, third]), spy([first]),
                     spy([first, [str(SECOND), None], third])):
            s3 = store()
            pt.load_and_build(s3, "bucket", now=NOW)
            s3.puts.clear()
            lose(s3)
            doc = pt.load_and_build(s3, "bucket", now=NOW)
            self.assertEqual((doc["as_of"], doc["inputs"]["nav"]["rows"]), (str(THIRD), 3))
            self.assertEqual(s3.puts, [])

    def test_corrected_record_does_not_prove_a_kept_value_flow_free(self):
        s3 = store()
        pt.load_and_build(s3, "bucket", now=NOW, as_of=SECOND)
        corrected = {"broker_cash_cents": 200000, "ledger_cash_cents": 200000}
        for day in (SECOND, THIRD):
            key = pt.V2_RECONCILIATION_KEY.format(tenant=pt.V2_LEDGER_TENANT, day=day)
            s3.objects[key] = pt.encode(reconciliation(day) | corrected)
        doc = pt.load_and_build(s3, "bucket", now=NOW)
        self.assertEqual(doc["as_of"], str(THIRD))
        self.assertEqual(window(doc, "day")["cells"]["absolute"]["status"], "estimated")

    def test_kept_day_after_a_lost_one_names_the_missing_session(self):
        s3 = store()
        pt.load_and_build(s3, "bucket", now=NOW)
        del s3.objects[pt.PERF_NAV_KEY.format(day=SECOND)]
        del s3.objects[pt.V2_RECONCILIATION_KEY.format(tenant=pt.V2_LEDGER_TENANT, day=SECOND)]
        cell = window(pt.load_and_build(s3, "bucket", now=NOW), "day")["cells"]["absolute"]
        self.assertEqual(cell["status"], "estimated")
        self.assertIn(f"{pt.REASON_NAV_ROW_MISSING}:{SECOND}", cell["reasons"])

    def test_csv_wins_and_as_of_does_not_freeze_future_days(self):
        s3 = store()
        s3.objects[pt.NAV_KEY] += f"{SECOND},2000,settled_close\n".encode()
        doc = pt.load_and_build(s3, "bucket", now=NOW, as_of=SECOND)
        self.assertEqual(doc["growth_pct"]["portfolio"][str(SECOND)], 100.0)
        self.assertEqual(s3.puts, [])

    def test_dry_run_never_freezes_daily_or_backfill_values(self):
        s3 = store()
        self.assertEqual(pt.load_and_build(s3, "bucket", now=NOW, dry_run=True)["as_of"], str(THIRD))
        self.assertEqual(len(pt.load_and_backfill(s3, "bucket", now=NOW, dry_run=True)), 2)
        self.assertEqual(s3.puts, [])

    def test_ledger_access_denied_keeps_csv_document(self):
        s3 = store()
        get = s3.get_object

        def denied(Bucket, Key):
            if Bucket == pt.V2_LEDGER_BUCKET:
                raise S3Error("AccessDenied")
            return get(Bucket, Key)

        with patch.object(s3, "get_object", denied):
            doc = pt.load_and_build(s3, "bucket", now=NOW)
        expected = pt.build(
            pt.parse_nav_csv(s3.objects[pt.NAV_KEY].decode()), *pt.flows_from_journal([]),
            dict.fromkeys(DAYS[:3], 100), dict.fromkeys(DAYS[:3], 200), now=NOW,
        )
        self.assertEqual(doc, expected)
        self.assertEqual(s3.puts, [])

    def test_failed_save_stops_and_retry_reuses_earlier_snapshot(self):
        s3 = store()
        put = s3.put_object

        def fail_third(**kwargs):
            if kwargs["Key"] == pt.PERF_NAV_KEY.format(day=THIRD):
                raise S3Error("AccessDenied")
            put(**kwargs)

        with patch.object(s3, "put_object", fail_third), self.assertRaises(pt.PerfInputError):
            pt.load_and_build(s3, "bucket", now=NOW)
        pt.load_and_build(s3, "bucket", now=NOW)
        self.assertEqual(s3.puts, [pt.PERF_NAV_KEY.format(day=d) for d in (SECOND, THIRD)])

    def test_bad_snapshot_is_never_replaced(self):
        s3 = store()
        s3.objects[pt.PERF_NAV_KEY.format(day=SECOND)] = b"{}"
        with self.assertRaises(pt.PerfInputError):
            pt.load_and_build(s3, "bucket", now=NOW)
        self.assertEqual(s3.puts, [])

    def test_overlapping_writer_uses_winning_nav(self):
        s3 = store()
        put = s3.put_object

        def race(**kwargs):
            s3.objects[kwargs["Key"]] = pt.encode(json.loads(kwargs["Body"]) | {"nav": 2000})
            put(**kwargs)

        with patch.object(s3, "put_object", race):
            doc = pt.load_and_build(s3, "bucket", now=NOW, as_of=SECOND)
        self.assertEqual(doc["growth_pct"]["portfolio"][str(SECOND)], 100.0)
        self.assertEqual(s3.puts, [])
