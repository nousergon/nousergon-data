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

    def get_paginator(self, _name):
        return self

    def paginate(self, *, Bucket, Prefix):  # noqa: N803
        if "list" in self.denied:
            raise self.denied["list"]
        yield {"Contents": [{"Key": k} for k in sorted(self.objects) if k.startswith(Prefix)]}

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
    assert s3.puts == [pt.kept_nav_key(SECOND)]
    assert json.loads(s3.objects[pt.kept_nav_key(SECOND)]) == {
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
    assert s3.puts == [pt.kept_nav_key(THIRD)]


def test_a_later_run_never_changes_a_kept_value():
    s3 = store()
    pn.keep_newest(s3, "b", now=NOW)
    before = s3.objects[pt.kept_nav_key(SECOND)]
    s3.objects[close_key("AAA")] = closes(40, SECOND)
    assert pn.keep_newest(s3, "b", now=NOW) == "kept before"
    assert s3.objects[pt.kept_nav_key(SECOND)] == before


def test_a_run_beside_this_one_keeps_its_value(monkeypatch):
    s3 = store()
    s3.objects[pt.kept_nav_key(SECOND)] = b"{}"
    read = pn._read
    monkeypatch.setattr(pn, "_read", lambda *a: None if a[2] == pt.kept_nav_key(SECOND) else read(*a))
    assert pn.keep_newest(s3, "b", now=NOW) == "kept before"
    assert s3.objects[pt.kept_nav_key(SECOND)] == b"{}"


@pytest.mark.parametrize(("nav", "outcome"), [("2000", "in the file"), ("", "kept"), ("-1", "kept"), ("nan", "kept")])
def test_the_file_counts_only_where_it_has_a_usable_value(nav, outcome):
    s3 = store()
    s3.objects[pt.NAV_KEY] += f"{SECOND},{nav},settled_close\n".encode()
    assert pn.keep_newest(s3, "b", now=NOW) == outcome


@pytest.mark.parametrize("failure", [
    refusal("AccessDenied"), refusal("ConditionalRequestConflict"), ReadTimeoutError(endpoint_url=PRIVATE),
])
@pytest.mark.parametrize(("program", "where"), [
    (pn, "put"), (pn, pt.NAV_KEY), (pn, pt.kept_nav_key(SECOND)), (pn, ledger_key(SECOND)), (pn, close_key("BBB")),
    (pt, "list"), (pt, pt.NAV_KEY), (pt, close_key("SPY")),
])
def test_a_store_that_fails_ends_the_run_and_its_text_stays_out_of_the_log(
    program, where, failure, monkeypatch, caplog, capsys,
):
    s3 = store()
    s3.denied = {where: failure}
    monkeypatch.setattr(pn, "last_closed_trading_day", lambda _now: SECOND)
    monkeypatch.setattr("boto3.client", lambda _name: s3)
    assert pt.exit_code(lambda: program.main(["--bucket", "b"])) == 1
    assert s3.puts == []
    said = caplog.text + "".join(capsys.readouterr())
    assert type(failure).__name__ in said
    assert PRIVATE not in said and "BBB" not in said


def test_a_dry_run_keeps_nothing():
    s3 = store()
    assert pn.keep_newest(s3, "b", now=NOW, dry_run=True) == "would keep"
    assert s3.puts == []


EVENINGS = {SECOND: NOW, THIRD: datetime(2027, 1, 7, 2, tzinfo=UTC)}


def after_the_file():
    """Each evening ran once: the file ends on the first day, and the later two are kept."""
    s3 = store()
    s3.objects[close_key("SPY")] = s3.objects[close_key("QQQ")] = closes(100, FIRST, SECOND, THIRD)
    for now in EVENINGS.values():
        pn.keep_newest(s3, "b", now=now)
    return s3


def document(s3):
    return pt.load_and_build(s3, "b", now=EVENINGS[THIRD])


def day_return(doc):
    return next(w for w in doc["windows"] if w["id"] == "day")["cells"]["absolute"]


def test_the_document_moves_on_after_the_file_ends():
    doc = document(after_the_file())
    assert (doc["as_of"], doc["inputs"]["nav"]["rows"]) == (str(THIRD), 3)
    assert doc["growth_pct"]["portfolio"][str(THIRD)] == 32.0
    assert not any(pt.REASON_NAV_BASIS in reason for reason in day_return(doc)["reasons"])


@pytest.mark.parametrize("lost", [ledger_key(SECOND), close_key("AAA"), close_key("SPY")])
def test_a_lost_input_never_takes_a_kept_day_out_of_the_document(lost):
    s3 = after_the_file()
    s3.objects[lost] = closes(100, FIRST)
    doc = document(s3)
    assert (doc["as_of"], doc["inputs"]["nav"]["rows"]) == (str(THIRD), 3)


def test_the_file_wins_over_a_kept_day():
    s3 = after_the_file()
    s3.objects[pt.NAV_KEY] += f"{SECOND},2000,settled_close\n".encode()
    assert document(s3)["growth_pct"]["portfolio"][str(SECOND)] == 100.0


def test_a_session_without_a_row_is_named_even_if_the_index_history_lacks_it():
    s3 = after_the_file()
    del s3.objects[pt.kept_nav_key(SECOND)]
    s3.objects[close_key("SPY")] = closes(100, FIRST, THIRD)
    cell = day_return(document(s3))
    assert cell["status"] == "estimated"
    assert f"{pt.REASON_NAV_ROW_MISSING}:{SECOND}" in cell["reasons"]


@pytest.mark.parametrize("body", [b"{}", b"no json", b"[]"])
def test_a_damaged_kept_day_fails_the_run_and_stays(body):
    s3 = after_the_file()
    s3.objects[pt.kept_nav_key(SECOND)] = body
    with pytest.raises(pt.PerfInputError):
        document(s3)
    assert s3.objects[pt.kept_nav_key(SECOND)] == body


@pytest.mark.parametrize(("cash", "status"), [(100000, "ok"), (200000, "estimated")])
def test_a_record_corrected_later_does_not_prove_a_kept_value_free_of_transfers(cash, status):
    s3 = after_the_file()
    for day in (SECOND, THIRD):
        s3.objects[ledger_key(day)] = record(
            day, broker_cash_cents=cash, ledger_cash_cents=cash, ledger_positions={"AAA": 2, "BBB": 1}, breaks=[],
            checks={"roll_forward": {"ties": True}, "completeness": {"missing": []}},
        )
        s3.objects[pt.V2_JOURNAL_KEY.format(tenant=pt.V2_LEDGER_TENANT, day=day)] = pt.encode(
            {"schema_version": pt.V2_JOURNAL_SCHEMA, "trading_day": str(day), "entries": []}
        )
    assert day_return(document(s3))["status"] == status


@pytest.mark.parametrize("lost", [ledger_key(THIRD), close_key("AAA")])
def test_an_older_session_is_never_published_as_the_newest(lost, monkeypatch):
    s3 = store()
    s3.objects[close_key("SPY")] = s3.objects[close_key("QQQ")] = closes(100, FIRST, SECOND, THIRD)
    s3.objects[pt.NAV_KEY] += f"{THIRD},,settled_close\n".encode()
    for module in (pn, pt):
        monkeypatch.setattr(module, "last_closed_trading_day", lambda _now: THIRD)
    monkeypatch.setattr("boto3.client", lambda _name: s3)
    was, s3.objects[lost] = s3.objects[lost], b"{}"
    evening = [lambda: pn.main(["--bucket", "b"]), lambda: pt.main(["--bucket", "b"])]
    assert [pt.exit_code(step) for step in evening] == [0, 1]
    assert pt.main(["--bucket", "b", "--as-of", str(THIRD)]) == 0
    assert pt.LATEST_KEY not in s3.objects
    s3.objects[lost] = was
    assert [pt.exit_code(step) for step in evening] == [0, 0]
    assert json.loads(s3.objects[pt.LATEST_KEY])["as_of"] == str(THIRD)
