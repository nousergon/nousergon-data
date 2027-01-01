"""Regression checks for the post-close reconcile pipeline and its backstops."""

import importlib.util
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

INFRA = Path(__file__).resolve().parents[1] / "infrastructure"
DEFINITION = json.loads((INFRA / "step_function_eod_reconcile.json").read_text())
STATES = DEFINITION["States"]


def _load_lambda(name):
    root = INFRA / "lambdas"
    spec = importlib.util.spec_from_file_location(name, root / name / "index.py")
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    with patch.object(sys, "path", [str(root), *sys.path]):
        spec.loader.exec_module(module)
    return module


def _probe_route(met):
    probe = STATES["ProbeEODReconcilePrecondition"]
    gate = STATES[probe["Next"]]
    override, gap, unknown = gate["Choices"]
    assert {"Variable": "$.pipeline_role", "StringEquals": "operator-replay"} in override["And"]
    path = probe["ResultPath"] + ".Payload.precondition_met"
    assert gap["And"] == [
        {"Variable": path, "IsPresent": True},
        {"Variable": path, "BooleanEquals": False},
    ]
    if met is None:
        return unknown["Next"]
    return gap["Next"] if met is gap["And"][1]["BooleanEquals"] else gate["Default"]


def test_good_evening_reaches_normal_success_without_stranded_states():
    seen = set()
    pending = [DEFINITION["StartAt"]]
    while pending:
        name = pending.pop()
        if name in seen:
            continue
        seen.add(name)
        state = STATES[name]
        pending.extend(state[k] for k in ("Next", "Default") if k in state)
        for key in ("Choices", "Catch"):
            pending.extend(rule["Next"] for rule in state.get(key, []))
    assert seen == STATES.keys()
    assert "executor/eod_reconcile.py" not in json.dumps(STATES)
    assert seen.isdisjoint({"WaitForEOD", "CheckEODStatus", "EODStatusError", "EODWait"})
    # The retired step keeps its name for the pipeline registry, and runs nothing.
    assert STATES["EODReconcile"]["Type"] == "Pass"

    # A box already running at startup is left alone. Weekly-only skips the launch.
    retired = _probe_route(True)
    assert retired == "EODReconcile"
    cleanup = STATES[retired]["Next"]
    assert cleanup == "CheckBoxOwnedBeforeStop"
    notify = STATES[cleanup]["Default"]
    cadence = STATES[STATES[notify]["Next"]]["Next"]
    outcome = next(c["Next"] for c in STATES[cadence]["Choices"] if c.get("StringEquals") == "weekly-only")
    marker = STATES[outcome]["Default"]
    assert marker == "WriteCompletionMarkerNormal"
    assert STATES[marker]["Next"] == "NormalSucceeded"
    assert STATES["NormalSucceeded"]["Type"] == "Succeed"


def test_marker_alone_prevents_a_second_evening_start():
    backstop = _load_lambda("eod-backstop")
    now = datetime(2026, 9, 30, 2, 15, tzinfo=timezone.utc)
    with patch.object(backstop, "datetime") as clock, \
         patch.object(backstop, "is_trading_day", return_value=True), \
         patch.object(backstop, "_running", return_value=False), \
         patch.object(backstop.boto3, "client") as client, \
         patch.object(backstop, "_start_reconcile") as start:
        clock.now.return_value = now
        s3 = client.return_value
        s3.head_object.return_value = {"ContentLength": 123}
        result = backstop.handler({"mode": "reconcile-backstop"}, None)
    assert result["action"] == "noop"
    assert result["reason"] == "completion_marker_present"
    s3.head_object.assert_called_once()
    key = s3.head_object.call_args.kwargs["Key"]
    assert key.endswith("/2026-09-29.json")
    assert STATES["WriteCompletionMarkerNormal"]["Parameters"]["Key.$"] == (
        "States.Format('" + key.replace("2026-09-29", "{}") + "', $.run_date)"
    )
    s3.get_object.assert_not_called()
    start.assert_not_called()


def test_missing_snapshot_is_retried_and_still_pages_if_absent():
    from botocore.exceptions import ClientError

    success = STATES["CheckRefreshExecutorDeployStatus"]["Choices"][0]
    assert success["StringEquals"] == "Success"
    assert success["Next"] == "CaptureSnapshot"
    commands = STATES["CaptureSnapshot"]["Parameters"]["Parameters"]["commands.$"]
    assert commands.index("head-object") < commands.index("executor/snapshot_capturer.py")

    check = _load_lambda("eod-snapshot-existence-check")
    with patch.object(check, "is_trading_day", return_value=True), \
         patch.object(check, "datetime") as clock, \
         patch.object(check.boto3, "client") as client, \
         patch.object(check.alerts, "publish") as publish:
        clock.now.return_value = datetime(2026, 9, 29, 23, 30, tzinfo=check._ET)
        client.return_value.head_object.side_effect = ClientError(
            {"Error": {"Code": "404"}}, "HeadObject"
        )
        assert check.handler({}, None)["reason"] == "snapshot_absent"
    publish.assert_called_once()
    assert publish.call_args.kwargs["severity"] == "critical"
    client.return_value.get_object.assert_not_called()


def test_missing_closes_still_alert_and_retry_collection():
    gap = _probe_route(False)
    assert gap == "SkipEODReconcileDataGap"
    # An unusable verdict ends the run degraded instead of re-collecting.
    assert _probe_route(None) == "SetPreconditionUnconfirmedDegraded"
    assert STATES[gap]["Resource"].endswith(":sns:publish")
    name = gap
    for edge in ("Next", "Next", "Default", "Next", "Default"):
        name = STATES[name][edge]
    assert name == "HealStartCollection"
    assert STATES[name]["Resource"].endswith(":states:startExecution.sync:2")
    assert STATES[name]["Next"] == "HealReProbe"
