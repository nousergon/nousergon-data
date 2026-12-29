"""observability-policy §7.2b (Brian, 2026-11-06): the pipelines notifier sends
ONE chat message a day, on the day's closing terminal, success or failure.
RUNNING, preflight and every other terminal send nothing to the chat."""
from __future__ import annotations

import importlib.util
import sys
import types
from datetime import datetime, timezone
from pathlib import Path

import pytest

LAMBDA = Path(__file__).resolve().parents[1] / "infrastructure" / "lambdas" / "sf-telegram-notifier"
ARN = "arn:aws:states:us-east-1:111111111111:stateMachine:"


@pytest.fixture
def mod(monkeypatch):
    sent: list[dict] = []
    emitted: list[dict] = []
    fdt = types.ModuleType("flow_doctor_telegram")
    fdt.build_flow_doctor_config = lambda *a, **k: {}
    fdt.notify_via_flow_doctor = lambda text, **kw: sent.append({"text": text, **kw}) or True
    fleet = types.ModuleType("nousergon_lib.flow_doctor_fleet")
    fleet.FleetTelegramTopic = types.SimpleNamespace(PIPELINE="pipeline")
    fleet.PIPELINE_OBSERVER_TELEGRAM_TOPICS = ()
    nl = types.ModuleType("nousergon_lib")
    fe = types.ModuleType("krepis.fleet_events")
    fe.emit_alert_event = lambda **kw: emitted.append(kw) or True
    kr = types.ModuleType("krepis")
    for name, m in {"flow_doctor_telegram": fdt, "nousergon_lib": nl,
                    "nousergon_lib.flow_doctor_fleet": fleet,
                    "krepis": kr, "krepis.fleet_events": fe}.items():
        monkeypatch.setitem(sys.modules, name, m)
    monkeypatch.syspath_prepend(str(LAMBDA))
    monkeypatch.syspath_prepend(str(LAMBDA.parent))
    spec = importlib.util.spec_from_file_location("sf_notifier_under_test", LAMBDA / "index.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    m._sent, m._emitted = sent, emitted
    m._describes = {}
    monkeypatch.setattr(m, "_describe_execution",
                        lambda arn: m._describes.get(arn, {"input": "{}"}))
    m._ddb_fake = _DDB()
    m._sf_fake = _SF({})
    monkeypatch.setattr(m.boto3, "client",
                        lambda name, *a, **k: m._ddb_fake if name == "dynamodb" else m._sf_fake)
    return m


class _ConditionalCheckFailed(Exception):
    response = {"Error": {"Code": "ConditionalCheckFailedException"}}


class _DDB:
    """The two DynamoDB calls the notifier makes, with real condition semantics
    for the one ConditionExpression it uses."""

    def __init__(self):
        self.items: dict[str, dict] = {}

    def put_item(self, TableName, Item, ConditionExpression=None, **kw):
        pk = Item["pk"]["S"]
        if ConditionExpression:
            assert ConditionExpression == "attribute_not_exists(pk) OR #st = :failed"
            prior = self.items.get(pk)
            if prior is not None and prior.get("state", {}).get("S") != "failed":
                raise _ConditionalCheckFailed()
        self.items[pk] = Item

    def get_item(self, TableName, Key, **kw):
        item = self.items.get(Key["pk"]["S"])
        return {"Item": item} if item else {}


class _SF:
    """``list_executions`` with real paging: ``page_size`` runs a page and a
    ``nextToken`` while more remain, ignoring ``maxResults`` beyond it."""

    def __init__(self, by_name, page_size=None):
        self.by_name = by_name
        self.page_size = page_size
        self.calls = 0

    def list_executions(self, stateMachineArn, maxResults, nextToken=None):
        self.calls += 1
        name = stateMachineArn.rsplit(":", 1)[-1]
        if name == "boom":
            raise RuntimeError("x")
        runs = self.by_name.get(name, [])
        size = min(maxResults, self.page_size or maxResults)
        start = int(nextToken or 0)
        resp = {"executions": runs[start:start + size]}
        if start + size < len(runs):
            resp["nextToken"] = str(start + size)
        return resp


def _event(name, status):
    return {"detail": {"stateMachineArn": ARN + name, "status": status,
                       "executionArn": f"arn:x:{name}:1", "name": f"{name}-2026-11-06"}}


@pytest.mark.parametrize("name,status", [
    ("ne-preopen-trading-pipeline", "RUNNING"),
    ("ne-preopen-trading-pipeline", "SUCCEEDED"),
    ("ne-postclose-trading-pipeline", "FAILED"),
    ("ne-postclose-reconcile-pipeline", "RUNNING"),
    ("alpha-engine-groom-dispatch", "FAILED"),
])
def test_only_the_day_closer_reaches_the_chat(mod, name, status):
    out = mod.handler(_event(name, status), None)
    assert out["telegram_sent"] is False and mod._sent == []


def test_a_mid_day_failure_is_recorded_not_sent(mod):
    mod.handler(_event("ne-postclose-trading-pipeline", "FAILED"), None)
    assert mod._sent == [] and len(mod._emitted) == 1
    assert mod._emitted[0]["delivery_tier"] == "tracked-only"


def test_the_closer_sends_one_message_naming_the_day(mod, monkeypatch):
    now = datetime.now(timezone.utc)
    sf = _SF({
        "ne-preopen-trading-pipeline": [{"name": "a", "status": "SUCCEEDED", "startDate": now}],
        "ne-postclose-trading-pipeline": [{"name": "b", "status": "FAILED", "startDate": now}],
        "ne-postclose-reconcile-pipeline": [{"name": "c", "status": "SUCCEEDED", "startDate": now}],
    })
    mod._sf_fake = sf
    mod.handler(_event("ne-postclose-reconcile-pipeline", "SUCCEEDED"), None)
    assert len(mod._sent) == 1
    text = mod._sent[0]["text"]
    assert "2 of 3 succeeded" in text and "Post-close Trading SF (failed)" in text
    assert text.endswith(mod._PIPELINES_URL)


def test_day_message_all_green_and_unreadable_never_reads_clean(mod):
    assert mod.day_message("2026-11-06", [("A", "SUCCEEDED"), ("B", "SUCCEEDED")]).startswith(
        "✅ Pipelines 2026-11-06: all 2 succeeded.")
    assert "0 of 1 succeeded" in mod.day_message("d", [("A", "UNREADABLE")])


def test_old_pipelines_failing_say_so_and_do_not_turn_the_day_red(mod):
    """Every weekday from 12-05 the two old pipelines failed and the message
    said red, "Tonight's sweep fixes them", which nothing did."""
    outcomes = [("Pre-open Trading SF", "FAILED"), ("Post-close Reconcile SF", "TIMED_OUT")]
    text = mod.day_message("2026-12-28", outcomes)
    assert text.startswith("⚪ Pipelines 2026-12-28: 0 of 2 succeeded.")
    assert "old system, trading is not affected" in text and "2027-01-07" in text
    assert "sweep" not in text
    assert mod.day_failed(outcomes) is False


@pytest.mark.parametrize("label", ["Weekly Freshness SF", "Post-close Trading SF"])
def test_any_other_pipeline_failing_still_turns_the_day_red(mod, label):
    outcomes = [("Pre-open Trading SF", "FAILED"), (label, "FAILED")]
    text = mod.day_message("d", outcomes)
    assert text.startswith(f"\U0001f534 Pipelines d: 0 of 2 succeeded. Failed: {label} (failed).")
    assert "Old pipelines failed: Pre-open Trading SF (failed)" in text
    assert mod.day_failed(outcomes) is True


@pytest.mark.parametrize("status", [
    "UNREADABLE", "UNKNOWN", "RUNNING", "SUCCEEDED, eod artifacts missing",
    "FAILED, eod artifacts missing", "FAILED, eod artifacts unverified"])
def test_an_old_pipeline_that_cannot_be_read_or_is_unfinished_still_warns(mod, status):
    outcomes = [("Post-close Reconcile SF", status)]
    assert mod.day_failed(outcomes) is True
    assert mod.day_message("d", outcomes).startswith("\U0001f534")


def test_a_degraded_reconcile_keeps_its_artifact_finding_and_warns(mod):
    """Review of nousergon-data#2719: the reconcile's DegradedRun terminal is
    FAILED, and its artifact check must not be dropped as a plain failure."""
    assert mod._run_concern("FAILED", hollow_suspect=True, needs_triage=True,
                            artifact_concern="eod artifacts missing") == "eod artifacts missing"
    now = datetime.now(timezone.utc).timestamp()
    run = _run(_RECONCILE, "FAILED", datetime.fromtimestamp(now - 60, tz=timezone.utc))
    outcomes = mod._day_outcomes(ARN + _RECONCILE, sf_client=_SF({_RECONCILE: [run]}), now_s=now,
                                 concerns={run["executionArn"]: "eod artifacts missing"})
    assert outcomes == [("Post-close Reconcile SF", "FAILED, eod artifacts missing")]
    assert mod.day_failed(outcomes) is True


def test_an_old_pipeline_failure_whose_run_cannot_be_described_warns(mod):
    """Review of nousergon-data#2719: an unreadable description is never
    taken for a plain, counted failure."""
    now = datetime.now(timezone.utc).timestamp()
    name = "ne-preopen-trading-pipeline"
    run = _run(name, "FAILED", datetime.fromtimestamp(now - 60, tz=timezone.utc))
    mod._describes[run["executionArn"]] = None
    outcomes = mod._day_outcomes(ARN + _RECONCILE, sf_client=_SF({name: [run]}), now_s=now)
    assert outcomes == [("Pre-open Trading SF", "UNREADABLE")]
    assert mod.day_failed(outcomes) is True


def test_runs_outside_the_window_and_preflights_are_not_counted(mod):
    now = datetime.now(timezone.utc).timestamp()
    old = datetime.fromtimestamp(now - 30 * 3600, tz=timezone.utc)
    sf = _SF({"ne-preopen-trading-pipeline": [{"name": "x", "status": "FAILED", "startDate": old}],
              "ne-postclose-trading-pipeline": [{"name": "preflight-1", "status": "FAILED",
                                                 "startDate": datetime.now(timezone.utc)}]})
    assert mod._day_outcomes(ARN + "ne-postclose-reconcile-pipeline", sf_client=sf, now_s=now) == []


# --- alpha-engine-config-I13334 review findings (2026-11-10) -----------------

_PARTIAL = {"input": '{"skip_collect": true, "skip_reconcile": true}'}
_RECONCILE = "ne-postclose-reconcile-pipeline"


def _run(name, status, start, *, run=None):
    return {"name": run or f"{name}-run", "status": status, "startDate": start,
            "executionArn": f"arn:x:{name}:{run or 'run'}"}


@pytest.mark.parametrize("canonical,partial", [("FAILED", "SUCCEEDED"), ("SUCCEEDED", "FAILED")])
def test_a_later_partial_run_never_stands_in_for_the_cadence_run(mod, canonical, partial):
    """dc97b6c5e22be24e: a later director-verify-* run (skip_* flags, no
    pipeline_role) replaced the canonical run's outcome, in either direction."""
    now = datetime.now(timezone.utc).timestamp()
    early = datetime.fromtimestamp(now - 3600, tz=timezone.utc)
    late = datetime.fromtimestamp(now - 60, tz=timezone.utc)
    name = "ne-postclose-trading-pipeline"
    verify = _run(name, partial, late, run="director-verify-20261106T210000Z")
    mod._describes[verify["executionArn"]] = _PARTIAL
    sf = _SF({name: [verify, _run(name, canonical, early, run="eod-2026-11-06")]})
    assert mod._day_outcomes(ARN + _RECONCILE, sf_client=sf, now_s=now) == [
        ("Post-close Trading SF", canonical)]


def test_a_shell_run_is_not_counted_either(mod):
    now = datetime.now(timezone.utc).timestamp()
    name = "ne-preopen-trading-pipeline"
    shell = _run(name, "FAILED", datetime.fromtimestamp(now - 60, tz=timezone.utc), run="manual-1")
    mod._describes[shell["executionArn"]] = {"input": '{"shell_run": true}'}
    sf = _SF({name: [shell]})
    assert mod._day_outcomes(ARN + _RECONCILE, sf_client=sf, now_s=now) == []


def _reconcile_succeeded_missing_artifacts(mod, monkeypatch):
    monkeypatch.setattr(mod, "verify_eod_artifacts", lambda s3, run_date: types.SimpleNamespace(
        all_present=False, completion_marker_present=True, pnl_row_present=False,
        run_date=run_date))
    monkeypatch.setattr(mod, "format_eod_artifact_lines", lambda st: ["⚠️ *ARTIFACT(S) MISSING*"])
    monkeypatch.setattr(mod, "build_execution_digest", lambda **kw: ([], False, None))
    monkeypatch.setattr(mod, "terminal_resolution_line", lambda *a: None)


def test_a_reconcile_that_succeeded_without_its_artifacts_is_not_clean(mod, monkeypatch):
    """7f7bc35fc4f871f8: the per-run report flags missing EOD artifacts, but the
    day message read only the raw status and said all N succeeded."""
    _reconcile_succeeded_missing_artifacts(mod, monkeypatch)
    now = datetime.now(timezone.utc)
    mod._sf_fake = _SF({
        "ne-preopen-trading-pipeline": [_run("ne-preopen-trading-pipeline", "SUCCEEDED", now)],
        _RECONCILE: [{"name": f"{_RECONCILE}-2026-11-06", "status": "SUCCEEDED",
                      "startDate": now, "executionArn": f"arn:x:{_RECONCILE}:1"}],
    })
    mod.handler(_event(_RECONCILE, "SUCCEEDED"), None)
    assert len(mod._sent) == 1
    text = mod._sent[0]["text"]
    assert "all 2 succeeded" not in text
    assert "1 of 2 succeeded" in text
    assert "Post-close Reconcile SF (succeeded, eod artifacts missing)" in text
    assert mod._sent[0]["severity"] == "warning"


def test_an_earlier_hollow_success_is_not_clean_on_the_day(mod, monkeypatch):
    """Same finding, for a run whose concern was recorded by an earlier
    invocation (a hollow pre-open success): the closer reads the ledger."""
    monkeypatch.setattr(mod, "build_execution_digest", lambda **kw: ([], True, None))
    monkeypatch.setattr(mod, "terminal_resolution_line", lambda *a: None)
    mod.handler(_event("ne-preopen-trading-pipeline", "SUCCEEDED"), None)
    now = datetime.now(timezone.utc).timestamp()
    sf = _SF({"ne-preopen-trading-pipeline": [{
        "name": "x", "status": "SUCCEEDED", "startDate": now,
        "executionArn": "arn:x:ne-preopen-trading-pipeline:1"}]})
    assert mod._day_outcomes(ARN + _RECONCILE, sf_client=sf, now_s=now) == [
        ("Pre-open Trading SF", "SUCCEEDED, hollow-suspect")]


def _all_green(mod):
    now = datetime.now(timezone.utc)
    mod._sf_fake = _SF({_RECONCILE: [{"name": "c", "status": "SUCCEEDED", "startDate": now,
                                      "executionArn": f"arn:x:{_RECONCILE}:1"}]})
    return now


def test_a_closer_rerun_later_the_same_day_sends_nothing(mod, monkeypatch):
    """273e2edd886bfd5b: the per-day dedup_key only lived as long as
    flow-doctor's 1-minute cooldown; a re-run hours later sent a second message."""
    monkeypatch.setattr(mod, "build_execution_digest", lambda **kw: ([], False, None))
    monkeypatch.setattr(mod, "verify_eod_artifacts", lambda s3, run_date: types.SimpleNamespace(
        all_present=True, run_date=run_date))
    monkeypatch.setattr(mod, "format_eod_artifact_lines", lambda st: [])
    _all_green(mod)
    first = mod.handler(_event(_RECONCILE, "SUCCEEDED"), None)
    rerun = _event(_RECONCILE, "FAILED")
    rerun["detail"]["executionArn"] = f"arn:x:{_RECONCILE}:2"
    second = mod.handler(rerun, None)
    assert first["day_message_sent"] is True and second["day_message_sent"] is False
    assert len(mod._sent) == 1


def test_a_failed_send_can_be_retried_by_a_later_closer(mod, monkeypatch):
    monkeypatch.setattr(mod, "build_execution_digest", lambda **kw: ([], False, None))
    monkeypatch.setattr(mod, "verify_eod_artifacts", lambda s3, run_date: types.SimpleNamespace(
        all_present=True, run_date=run_date))
    monkeypatch.setattr(mod, "format_eod_artifact_lines", lambda st: [])
    _all_green(mod)
    attempts: list[str] = []
    monkeypatch.setattr(mod, "notify_via_flow_doctor",
                        lambda text, **kw: attempts.append(text) or len(attempts) > 1)
    assert mod.handler(_event(_RECONCILE, "SUCCEEDED"), None)["day_message_sent"] is False
    assert mod.handler(_event(_RECONCILE, "SUCCEEDED"), None)["day_message_sent"] is True
    assert len(attempts) == 2


def test_an_unreadable_claim_store_still_sends(mod, monkeypatch):
    def boom(**kw):
        raise RuntimeError("throttled")
    monkeypatch.setattr(mod._ddb_fake, "put_item", boom)
    assert mod._claim_day("k", now_s=0.0) is True


# --- cross-family review of nousergon-data#2459 (2026-11-10) -----------------

def test_a_send_that_raises_releases_the_claim_so_a_retry_can_still_send(mod, monkeypatch):
    """HIGH: the claim was released only on a False return. A raise from
    notify_event / send_raw left it claimed, and every later closer terminal
    or Lambda retry was refused, so the day's message was lost for good."""
    _all_green(mod)
    attempts: list[str] = []

    def flaky(text, **kw):
        attempts.append(text)
        if len(attempts) == 1:
            raise RuntimeError("telegram send_raw blew up")
        return True

    monkeypatch.setattr(mod, "notify_via_flow_doctor", flaky)
    detail = _event(_RECONCILE, "SUCCEEDED")["detail"]
    with pytest.raises(RuntimeError, match="send_raw"):
        mod._send_day_message(detail)
    assert mod._send_day_message(detail) is True
    assert len(attempts) == 2


def test_a_raise_while_reading_outcomes_releases_the_claim_too(mod, monkeypatch):
    _all_green(mod)
    calls = {"n": 0}
    real = mod._day_outcomes

    def flaky(*a, **kw):
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("describe blew up")
        return real(*a, **kw)

    monkeypatch.setattr(mod, "_day_outcomes", flaky)
    detail = _event(_RECONCILE, "SUCCEEDED")["detail"]
    with pytest.raises(RuntimeError):
        mod._send_day_message(detail)
    assert mod._send_day_message(detail) is True
    assert len(mod._sent) == 1


def test_a_delivered_message_keeps_its_claim(mod):
    _all_green(mod)
    detail = _event(_RECONCILE, "SUCCEEDED")["detail"]
    assert mod._send_day_message(detail) is True
    assert mod._send_day_message(detail) is False
    assert len(mod._sent) == 1


def _partials(mod, name, n, now):
    runs = []
    for i in range(n):
        r = _run(name, "SUCCEEDED", datetime.fromtimestamp(now - 60 - i, tz=timezone.utc),
                 run=f"director-verify-{i}")
        mod._describes[r["executionArn"]] = _PARTIAL
        runs.append(r)
    return runs


def test_the_cadence_run_behind_a_full_page_of_partials_is_still_counted(mod):
    """MEDIUM: one 10-run page was read and nextToken ignored, so ten newer
    partial runs hid the cadence run and the pipeline vanished from the day."""
    now = datetime.now(timezone.utc).timestamp()
    name = "ne-postclose-trading-pipeline"
    cadence = _run(name, "FAILED", datetime.fromtimestamp(now - 3600, tz=timezone.utc),
                   run="eod-2026-11-06")
    sf = _SF({name: [*_partials(mod, name, 10, now), cadence]}, page_size=10)
    assert mod._day_outcomes(ARN + _RECONCILE, sf_client=sf, now_s=now) == [
        ("Post-close Trading SF", "FAILED")]


def test_paging_stops_at_the_window_edge(mod):
    now = datetime.now(timezone.utc).timestamp()
    name = "ne-postclose-trading-pipeline"
    old = [_run(name, "FAILED", datetime.fromtimestamp(now - 30 * 3600 - i, tz=timezone.utc),
                run=f"old-{i}") for i in range(30)]
    sf = _SF({name: [*_partials(mod, name, 5, now), *old]}, page_size=10)
    assert mod._day_outcomes(ARN + _RECONCILE, sf_client=sf, now_s=now) == []
    assert sf.calls == len(mod._DAY_PIPELINES)  # one page each: the first already left the window


def test_running_out_of_pages_inside_the_window_reads_unreadable(mod, monkeypatch):
    monkeypatch.setattr(mod, "_DAY_LIST_MAX_PAGES", 2)
    now = datetime.now(timezone.utc).timestamp()
    name = "ne-postclose-trading-pipeline"
    sf = _SF({name: _partials(mod, name, 30, now)}, page_size=10)
    assert mod._day_outcomes(ARN + _RECONCILE, sf_client=sf, now_s=now) == [
        ("Post-close Trading SF", "UNREADABLE")]
