"""Keeping the newest session's account value. Made-up records and closes only."""

import io
import json
from datetime import UTC, date, datetime

import pytest
from botocore.exceptions import ClientError, ReadTimeoutError

from data.derived import perf_nav as pn
from data.derived import perf_tracker as pt

FIRST, SECOND, THIRD = (date(2027, 1, d) for d in (4, 5, 6))
#: The evening of the second day in New York.
NOW = datetime(2027, 1, 6, 2, tzinfo=UTC)


PRIVATE = "the role behind this may not read BBB"


def refusal(code):
    return ClientError({"Error": {"Code": code, "Message": PRIVATE}}, "GetObject")


class FakeS3:
    def __init__(self, objects):
        self.objects = dict(objects)
        self.puts = []
        self.denied = {}

    def get_object(self, *, Bucket, Key):  # noqa: N803 (boto3's names)
        if Key in self.denied or Key not in self.objects:
            raise self.denied.get(Key, refusal("NoSuchKey"))
        return {"Body": io.BytesIO(self.objects[Key])}

    def put_object(self, *, Bucket, Key, Body, ContentType, IfNoneMatch=None):  # noqa: N803
        if "put" in self.denied:
            raise self.denied["put"]
        if IfNoneMatch == "*" and Key in self.objects:
            raise refusal("PreconditionFailed")
        self.puts.append(Key)
        self.objects[Key] = Body


def ledger_key(day):
    return pt.V2_RECONCILIATION_KEY.format(tenant=pt.V2_LEDGER_TENANT, day=day)


def close_key(symbol):
    return pt.CLOSE_HISTORY_KEY.format(symbol=symbol)


def record(day, **changed):
    return pt.encode({
        "schema_version": pt.V2_RECONCILIATION_SCHEMA, "trading_day": str(day), "broker_cash_cents": 100000,
        "broker_accrued_interest_cents": 2000, "broker_positions": {"AAA": 2, "BBB": 1}, **changed,
    })


def closes(price, *days):
    return pt.encode({"closes": [[str(d), price] for d in days]})


def store():
    """The file ends on the first day; the ledger and the closes have the later two."""
    return FakeS3({
        pt.NAV_KEY: f"date,portfolio_nav,nav_basis\n{FIRST},1000,settled_close\n".encode(),
        close_key("AAA"): closes(50, FIRST, SECOND, THIRD), close_key("BBB"): closes(200, FIRST, SECOND, THIRD),
        ledger_key(SECOND): record(SECOND), ledger_key(THIRD): record(THIRD),
    })


def test_the_newest_session_is_kept_with_what_it_was_valued_from():
    s3 = store()
    assert pn.keep_newest(s3, "b", now=NOW) == "kept"
    assert s3.puts == [pn.key(SECOND)]
    assert json.loads(s3.objects[pn.key(SECOND)]) == {
        "schema_version": "perf_nav.v1", "day": str(SECOND), "nav": 1320.0, "nav_basis": "v2_ledger",
        "cash_cents": 100000, "shares": {"AAA": 2, "BBB": 1}, "generated_utc": "2027-01-06T02:00:00Z",
    }


@pytest.mark.parametrize(("where", "body"), [
    (ledger_key(SECOND), None),
    (ledger_key(SECOND), b"[]"),
    (ledger_key(SECOND), record(FIRST)),
    (ledger_key(SECOND), record(SECOND, broker_accrued_interest_cents=None)),
    (close_key("BBB"), None),
    (close_key("BBB"), closes(200, FIRST, THIRD)),
])
def test_an_unknown_part_keeps_nothing(where, body, caplog):
    s3 = store()
    s3.objects[where] = body
    if body is None:
        del s3.objects[where]
    assert pn.keep_newest(s3, "b", now=NOW) == "no value"
    assert s3.puts == []
    assert not any(private in caplog.text for private in ("AAA", "BBB", "1000"))


def test_an_older_session_is_never_valued_from_restated_closes():
    s3 = store()
    assert pn.keep_newest(s3, "b", now=datetime(2027, 1, 7, 2, tzinfo=UTC)) == "kept"
    assert s3.puts == [pn.key(THIRD)]


def test_a_later_run_never_changes_a_kept_value():
    s3 = store()
    pn.keep_newest(s3, "b", now=NOW)
    before = s3.objects[pn.key(SECOND)]
    s3.objects[close_key("AAA")] = closes(40, SECOND)
    assert pn.keep_newest(s3, "b", now=NOW) == "kept before"
    assert s3.objects[pn.key(SECOND)] == before


def test_a_run_beside_this_one_keeps_its_value(monkeypatch):
    s3 = store()
    s3.objects[pn.key(SECOND)] = b"{}"
    read = pn._read
    monkeypatch.setattr(pn, "_read", lambda *a: None if a[2] == pn.key(SECOND) else read(*a))
    assert pn.keep_newest(s3, "b", now=NOW) == "kept before"
    assert s3.objects[pn.key(SECOND)] == b"{}"


@pytest.mark.parametrize("nav", ["2000", ""])
def test_a_day_that_the_file_names_is_left_to_the_file(nav):
    s3 = store()
    s3.objects[pt.NAV_KEY] += f"{SECOND},{nav},settled_close\n".encode()
    assert pn.keep_newest(s3, "b", now=NOW) == "in the file"
    assert s3.puts == []


@pytest.mark.parametrize("failure", [
    refusal("AccessDenied"), refusal("ConditionalRequestConflict"), ReadTimeoutError(endpoint_url=PRIVATE),
])
@pytest.mark.parametrize("where", ["put", pt.NAV_KEY, pn.key(SECOND), ledger_key(SECOND), close_key("BBB")])
def test_a_store_that_fails_ends_the_run_and_its_text_stays_out_of_the_log(where, failure, monkeypatch, caplog, capsys):
    s3 = store()
    s3.denied = {where: failure}
    monkeypatch.setattr(pn, "last_closed_trading_day", lambda _now: SECOND)
    monkeypatch.setattr(pn.boto3, "client", lambda _name: s3)
    assert pn.main(["--bucket", "b"]) == 1
    assert s3.puts == []
    said = caplog.text + "".join(capsys.readouterr())
    assert type(failure).__name__ in said
    assert PRIVATE not in said and "BBB" not in said


def test_a_dry_run_keeps_nothing():
    s3 = store()
    assert pn.keep_newest(s3, "b", now=NOW, dry_run=True) == "would keep"
    assert s3.puts == []
