"""The EOD collection heals a missed session itself (strategy#233).

ne-postclose-reconcile-pipeline used to probe alpha-engine-eod-precondition-probe
and restart ne-data-collection-eod when the session had not landed. It goes off
on 2027-01-07, so ``data-collection.asl.json`` now ends every exit in
PreconditionGate: for eod it probes the session's sentinels, waits and re-runs
the workloads once while they are missing, then fails into the existing page.

Walked on the deployed definition with the shared walker
(``tests/test_guard_commissioning_empty_fresh.py``) and the dispatcher's real
``precondition-gate`` action; the workloads, the completion check and the probe
are modelled per attempt.
"""

from __future__ import annotations

import json

import pytest

from tests import test_guard_commissioning_empty_fresh as ef

START = "2026-12-22T23:15:00Z"  # 18:15 ET, the EOD schedule's fire time
SESSION = "2026-12-22"


class Run:
    """One execution: ``attempts`` lists, per pass, whether its workloads
    succeed and whether the completion check passes; ``probe`` lists the
    probe's answers in call order."""

    def __init__(self, collection: str, attempts: list[tuple[bool, bool]], probe: list[dict]):
        self.collection = collection
        self.attempts = attempts
        self.probe = list(probe)
        self.probed: list[str] = []
        self.pages: list[str] = []
        self.path: list[str] = []

    def _pass(self) -> int:
        return self.path.count("PrepareRetry")

    def tasks(self, name: str, state: dict, data: dict):
        if state["Resource"].endswith(":sns:publish"):
            self.pages.append(name)
            return None
        if name == "TradingDayCheck":
            return {"date": SESSION, "is_trading_day": True}
        if name == "LaunchWorkload":
            return {"data_spot": {"launched": True, "command_id": "cmd", "instance_id": "i-0"}}
        if name == "PollWorkload":
            status = "Success" if self.attempts[self._pass()][0] else "Failed"
            return {"Status": status, "StatusDetails": status}
        if name == "VerifyRunManifests":
            ok = self.attempts[self._pass()][1]
            return {"ok": ok, "failure_mode": None if ok else "manifest_missing",
                    "summary": "modelled", "findings": [], "units": []}
        if name == "SalvageOnFailure":
            return {"launched": False, "summary": "modelled"}
        if name == "PreconditionGate":
            return ef.dispatcher()._precondition_gate(
                {"action": "precondition-gate", **data, "result": data["collection_result"]})["gate"]
        if name == "ProbeEodPrecondition":
            self.probed.append(data["gate"]["run_date"])
            return self.probe.pop(0)
        raise AssertionError(f"task {name} not modelled")

    def run(self) -> tuple[str, dict]:
        asl = json.loads(ef.ASL_PATH.read_text())
        context = {"$$.Execution.Id": "arn:aws:states:::execution:gate", "$$.Execution.StartTime": START}
        final: dict = {}

        def tasks(name: str, state: dict, data: dict):
            final.clear()
            final.update(data)
            return self.tasks(name, state, data)

        terminal = ef._walk(asl["States"], asl["StartAt"], ef._deployed_input(self.collection),
                            tasks, self.path, context)
        return terminal, final


def _probe(met: bool, *, past_deadline: bool = False) -> dict:
    return {"precondition_met": met, "reason": "modelled sentinels", "run_date": SESSION,
            "past_deadline": past_deadline}


def test_eod_missed_reruns_the_collection_once_then_fails_into_the_page():
    """Every unit passes both times but the sentinels never land: one wait, one
    re-run of every workload, then exactly one page and CollectionFailed."""
    run = Run("eod", attempts=[(True, True), (True, True)], probe=[_probe(False), _probe(False)])
    terminal, final = run.run()
    assert terminal == "Fail" and run.path[-1] == "CollectionFailed", run.path
    assert run.path.count("WaitBeforeRetry") == 1
    assert run.path.count("RunWorkloads") == 2
    assert run.probed == [SESSION, SESSION]
    assert run.pages == ["NotifyFailure"]
    assert final["error"]["Error"] == "EodPreconditionUnmet"
    assert "after 1 re-run(s)" in final["error"]["Cause"]


def test_eod_missed_then_landed_on_the_rerun_succeeds_with_no_page():
    run = Run("eod", attempts=[(True, True), (True, True)], probe=[_probe(False), _probe(True)])
    terminal, _ = run.run()
    assert terminal == "Succeed" and run.path[-1] == "CollectionSucceeded", run.path
    assert run.path.count("RunWorkloads") == 2
    assert run.pages == []


def test_a_failed_eod_workload_with_its_session_missing_is_rerun_and_healed():
    """The old heal's main case: the collection FAILED and the sentinels are
    missing. The re-run lands them, so the day heals with no page."""
    run = Run("eod", attempts=[(False, False), (True, True)], probe=[_probe(False), _probe(True)])
    terminal, _ = run.run()
    assert terminal == "Succeed", run.path
    assert "SalvageOnFailure" not in run.path
    assert run.pages == []


def test_a_failed_eod_workload_whose_session_landed_still_pages_without_a_rerun():
    """A unit the probe does not read failed: re-running cannot be the fix, so
    the execution takes its own failure exit at once."""
    run = Run("eod", attempts=[(False, False)], probe=[_probe(True)])
    terminal, _ = run.run()
    assert terminal == "Fail" and "WaitBeforeRetry" not in run.path
    assert run.path[-3:] == ["SalvageOnFailure", "NotifyFailure", "CollectionFailed"]
    assert run.pages == ["NotifyFailure"]


def test_no_rerun_once_the_probe_deadline_has_passed():
    run = Run("eod", attempts=[(True, False)], probe=[_probe(False, past_deadline=True)])
    terminal, _ = run.run()
    assert terminal == "Fail" and "WaitBeforeRetry" not in run.path
    assert run.pages == ["NotifyCompletionFindings"]


@pytest.mark.parametrize("collection", ["morning", "weekly", "daily-heal"])
def test_other_collections_never_probe_or_rerun(collection):
    """One definition serves every ne-data-collection-* machine; the gate
    applies to eod only."""
    failed = Run(collection, attempts=[(False, False)], probe=[])
    assert failed.run()[0] == "Fail"
    assert "ProbeEodPrecondition" not in failed.path and "WaitBeforeRetry" not in failed.path
    assert failed.pages == ["NotifyFailure"]
    passed = Run(collection, attempts=[(True, True)], probe=[])
    assert passed.run()[0] == "Succeed" and passed.pages == []
    assert "ProbeEodPrecondition" not in passed.path


def test_the_rerun_budget_fits_inside_the_execution_timeout():
    """A re-run that outlives TimeoutSeconds ends TIMED_OUT, which skips
    NotifyFailure: the missed day would never page. Raising the cap or the wait
    must fail here, against the longest measured attempt."""
    asl = json.loads(ef.ASL_PATH.read_text())
    d = ef.dispatcher()
    attempts = d._PRECONDITION_GATE_MAX_RETRIES + 1
    wait = asl["States"]["WaitBeforeRetry"]["Seconds"]
    worst = attempts * d._PRECONDITION_GATE_MEASURED_MAX_ATTEMPT_SECONDS + (attempts - 1) * wait
    assert worst <= asl["TimeoutSeconds"], (worst, asl["TimeoutSeconds"])
