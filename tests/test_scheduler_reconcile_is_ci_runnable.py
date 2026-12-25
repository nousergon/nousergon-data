#!/usr/bin/env python3
"""The fleet-wide schedule drift check must keep seeing every codified rule.

alpha-engine-config-I5805. ``infrastructure/scheduler/check-schedule-drift.py``
discovers the EventBridge Scheduler rules each ``infrastructure/lambdas/*/deploy.sh``
declares and compares them with live AWS. A rule the checker cannot see is a
rule nobody checks, and reads as "no drift".

The groom-dispatcher half of this file (its reconcile block and deploy
workflow) was deleted with scheduled-groom-dispatcher (data-collector move,
row 19).
"""

from __future__ import annotations

import importlib.util
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
DRIFT_CHECKER = REPO_ROOT / "infrastructure" / "scheduler" / "check-schedule-drift.py"


def _load_checker():
    spec = importlib.util.spec_from_file_location("check_schedule_drift", DRIFT_CHECKER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class TestDriftCheckerSeesEveryDeclaredRule:
    def test_every_discovered_rule_has_a_nonempty_expression(self):
        checker = _load_checker()
        rules, _, _ = checker.discover_codified_rules()
        assert rules, "discovered no scheduler rules at all"
        for rule in rules:
            assert rule["expression"].startswith(("cron(", "rate(", "at(")), (
                f"{rule['name']} has expression {rule['expression']!r}, which is "
                "not a valid EventBridge Scheduler expression"
            )

    def test_unbalanced_arrays_are_reported_as_source_errors(self, tmp_path):
        """A name with no cron must fail loudly, not silently drop the rule."""
        checker = _load_checker()
        fake = tmp_path / "infrastructure" / "lambdas" / "broken"
        fake.mkdir(parents=True)
        (fake / "deploy.sh").write_text(
            'SCHED_NAMES=(\n  "a"\n  "b"\n)\nSCHED_CRONS=(\n  "cron(0 1 * * ? *)"\n)\n',
            encoding="utf-8",
        )
        checker.LAMBDAS_DIR = tmp_path / "infrastructure" / "lambdas"
        checker.REPO_ROOT = tmp_path
        _, errors, _ = checker.discover_codified_rules()
        assert errors and errors[0]["kind"] == "source-error", (
            f"unbalanced arrays should produce a source-error, got {errors}"
        )


class TestDailySweepStaysFleetWide:
    SWEEP_WORKFLOW = "sf-arn-drift-check.yml"

    def test_daily_sweep_stays_unscoped(self):
        """Fleet-wide coverage has to live somewhere, and this is the only place.

        The workflow now runs the checker twice — once scoped to changed deploy.sh
        files on PR events, once fleet-wide on schedule/workflow_dispatch. This
        test verifies the fleet-wide invocation is unscoped (the daily sweep must
        cover every schedule, including those from dispatchers whose deploy
        workflows don't exist).
        """
        sweep = (REPO_ROOT / ".github" / "workflows" / self.SWEEP_WORKFLOW).read_text(
            encoding="utf-8"
        )
        assert "check-schedule-drift.py" in sweep, (
            f"{self.SWEEP_WORKFLOW} must run the fleet-wide schedule drift check"
        )
        # Find every run: line that invokes the checker.
        invocations = [
            line.strip()
            for line in sweep.splitlines()
            if "check-schedule-drift.py" in line
        ]
        assert invocations, "no check-schedule-drift.py invocation found"
        # At least one invocation must be unscoped — the fleet-wide check that
        # runs on schedule/workflow_dispatch. On PRs, a separate scoped step
        # checks only the deploy.sh files the PR changed.
        unscoped = [
            inv for inv in invocations
            if "--source-file" not in inv and "--source " not in inv
        ]
        assert unscoped, (
            f"{self.SWEEP_WORKFLOW} must have at least one unscoped invocation. "
            "It owns no deploy, so it is the ONLY surface on which a sibling "
            "dispatcher's missing schedule can appear. Scoping every invocation "
            "would make findings like alpha-engine-config-I5815 permanently invisible."
        )
