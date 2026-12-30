"""Keeping each day's account value. Made-up records and closes only."""

import io
import json
from datetime import UTC, date, datetime

import pytest

from data.derived import perf_nav as pn
from data.derived import perf_tracker as pt

DAYS = [date(2027, 1, d) for d in (4, 5, 6, 7, 8)]
FIRST, SECOND, THIRD = DAYS[:3]
#: The evening of the third day in New York, and the weekend after the fifth.
NOW = datetime(2027, 1, 7, 2, tzinfo=UTC)
WEEKEND = datetime(2027, 1, 9, 12, tzinfo=UTC)


class S3Error(Exception):
    def __init__(self, code):
        self.response = {"Error": {"Code": code}}


class FakeS3:
    def __init__(self, objects):
        self.objects = dict(objects)
        self.puts = []
        self.refuse = None

    def get_object(self, Bucket, Key):  # noqa: N803 (boto3's names)
        if Key not in self.objects:
            raise S3Error("NoSuchKey")
        return {"Body": io.BytesIO(self.objects[Key])}

    def put_object(self, Bucket, Key, Body, ContentType, IfNoneMatch=None):  # noqa: N803
        if self.refuse or (IfNoneMatch == "*" and Key in self.objects):
            raise S3Error(self.refuse or "PreconditionFailed")
        self.puts.append(Key)
        self.objects[Key] = Body

    def get_paginator(self, _name):
        return self

    def paginate(self, Bucket, Prefix):  # noqa: N803
        yield {"Contents": [{"Key": k} for k in sorted(self.objects) if k.startswith(Prefix)]}


def ledger_key(day):
    return pt.V2_RECONCILIATION_KEY.format(tenant=pt.V2_LEDGER_TENANT, day=day)


def record(day, **changed):
    return pt.encode({
        "schema_version": pt.V2_RECONCILIATION_SCHEMA, "trading_day": str(day), "broker_cash_cents": 100000,
        "broker_accrued_interest_cents": 0, "broker_positions": {"AAA": 2, "BBB": 1}, **changed,
    })


def closes(days, price):
    return pt.encode({"closes": [[str(d), price] for d in days]})


def store(days=DAYS[:3]):
    """The file ends on the first day; the ledger has every later one."""
    s3 = FakeS3({pt.NAV_KEY: f"date,portfolio_nav,nav_basis\n{FIRST},1000,settled_close\n".encode()})
    for symbol, price in (("AAA", 50), ("BBB", 200)):
        s3.objects[pt.CLOSE_HISTORY_KEY.format(symbol=symbol)] = closes(days, price)
    for day in days[1:]:
        s3.objects[ledger_key(day)] = record(day)
    return s3


def kept(s3, day):
    return json.loads(s3.objects[pn.key(day)])


def test_each_day_after_the_file_is_kept_with_what_it_was_valued_from():
    s3 = store()
    s3.objects[ledger_key(THIRD)] = record(THIRD, broker_accrued_interest_cents=2000)
    assert pn.keep_new_days(s3, "b", now=NOW) == 2
    assert s3.puts == [pn.key(SECOND), pn.key(THIRD)]
    assert kept(s3, SECOND) == {
        "schema_version": "perf_nav.v1", "day": str(SECOND), "nav": 1300.0, "nav_basis": "v2_ledger",
        "cash_cents": 100000, "shares": {"AAA": 2, "BBB": 1}, "generated_utc": "2027-01-07T02:00:00Z",
    }
    assert kept(s3, THIRD)["nav"] == 1320.0


@pytest.mark.parametrize("lose", ["no record", "no interest", "old close", "another day"])
def test_the_first_day_without_a_value_ends_the_run(lose):
    s3 = store()
    if lose == "no record":
        del s3.objects[ledger_key(SECOND)]
    elif lose == "no interest":
        s3.objects[ledger_key(SECOND)] = record(SECOND, broker_accrued_interest_cents=None)
    elif lose == "old close":
        s3.objects[pt.CLOSE_HISTORY_KEY.format(symbol="BBB")] = closes([FIRST, THIRD], 200)
    else:
        s3.objects[ledger_key(SECOND)] = record(FIRST)
    assert pn.keep_new_days(s3, "b", now=NOW) == 0
    assert s3.puts == []


def test_a_day_of_the_file_without_a_usable_value_is_never_kept():
    s3 = store()
    s3.objects[pt.NAV_KEY] += f"{SECOND},,settled_close\n".encode()
    assert pn.keep_new_days(s3, "b", now=NOW) == 1
    assert s3.puts == [pn.key(THIRD)]


def test_a_session_that_has_not_closed_is_left_for_later():
    s3 = store()
    assert pn.keep_new_days(s3, "b", now=datetime(2027, 1, 6, 15, tzinfo=UTC)) == 1
    assert s3.puts == [pn.key(SECOND)]


def test_a_dividend_adjustment_never_changes_a_kept_value():
    s3 = store()
    pn.keep_new_days(s3, "b", now=NOW)
    before = s3.objects[pn.key(SECOND)]
    s3.objects[pt.CLOSE_HISTORY_KEY.format(symbol="AAA")] = closes(DAYS, 40)
    assert pn.keep_new_days(s3, "b", now=NOW) == 0
    assert s3.objects[pn.key(SECOND)] == before


def test_a_day_valued_late_says_so():
    s3 = store(DAYS)
    pn.keep_new_days(s3, "b", now=WEEKEND)
    assert [kept(s3, d)["nav_basis"] for d in DAYS[1:]] == ["v2_ledger_late"] * 2 + ["v2_ledger"] * 2


def test_a_run_beside_this_one_keeps_its_value(monkeypatch):
    s3 = store()
    s3.objects[pn.key(SECOND)] = b"{}"
    monkeypatch.setattr(pn, "kept_days", lambda *_: set())
    assert pn.keep_new_days(s3, "b", now=NOW) == 2
    assert s3.objects[pn.key(SECOND)] == b"{}"


@pytest.mark.parametrize("code", ["AccessDenied", "ConditionalRequestConflict"])
def test_a_write_that_may_not_have_happened_fails_the_run(code):
    s3 = store()
    s3.refuse = code
    with pytest.raises(pt.PerfInputError, match="cannot keep"):
        pn.keep_new_days(s3, "b", now=NOW)


def test_a_dry_run_keeps_nothing_and_logs_show_no_amount_or_symbol(caplog):
    caplog.set_level("INFO")
    s3 = store()
    del s3.objects[pt.CLOSE_HISTORY_KEY.format(symbol="BBB")]
    pn.keep_new_days(s3, "b", now=NOW)
    s3 = store()
    assert pn.keep_new_days(s3, "b", now=NOW, dry_run=True) == 2
    assert s3.puts == []
    assert "new=2" in caplog.text
    assert not any(private in caplog.text for private in ("1300", "BBB", "AAA"))
