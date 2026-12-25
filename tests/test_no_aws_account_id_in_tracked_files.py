"""No real AWS account id in any tracked file of this PUBLIC repository.

The failure this prevents: a commit puts the account id into a public file
(an ARN in a policy, a default in a deploy script, a fixture copied from a
live execution), where every reader and every fork keeps it.

How it finds the id without naming it. A test that held the literal would
commit the literal, and a hash of a 12-digit number can be brute-forced. So
the guard matches by CONTEXT instead: any 12-digit number in the account
field of an ARN, in an `account_id`-style assignment, or in a CloudTrail
`AWSLogs/<id>/` prefix is an account id. Only documentation placeholders
pass (AWS's own 123456789012 and 111122223333, and one digit repeated twelve
times). This catches every account, not only today's, and ignores the many
12-digit numbers that are timestamps or prices.

Code resolves the real id at run time instead: deploy scripts call
`resolve_account_id` (infrastructure/lambdas/_shared/account_id.sh, from
`aws sts get-caller-identity`), workflows read `vars.AWS_ACCOUNT_ID`.

`REMAINING` is a burndown, not an allowlist: files that still carry the id
because moving them needs a deploy-path or cross-repo change. It may only
shrink; an entry whose file no longer carries an id fails as stale.
"""

from __future__ import annotations

import pathlib
import re
import subprocess

import pytest

REPO = pathlib.Path(__file__).resolve().parents[1]

_ARN = re.compile(r"arn:aws[a-z-]*:[a-z0-9-]*:[a-z0-9-]*:(\d{12})(?=[:/])")
_ASSIGNMENT = re.compile(
    r"(?i)(?:account[_-]?id|_account|\baccount)[\"']?\s*[:=]\s*"
    r"(?:os\.environ\.get\([^,]+,\s*)?[\"']?(?:\$\{[A-Z_]+:-)?(\d{12})\b"
)
_CLOUDTRAIL_PREFIX = re.compile(r"AWSLogs/(\d{12})/")
_PATTERNS = (_ARN, _ASSIGNMENT, _CLOUDTRAIL_PREFIX)

_DOCUMENTATION_IDS = frozenset({"123456789012", "111122223333"})

# path -> what moves it. Remove an entry in the change that moves the file.
_IAM = "IAM policy JSON: nous-ergon-ops iam check-drift.py reads it raw; render ${ACCOUNT_ID} there first"
_SF = "Step Functions definition: needs a deploy-time substitution and check-definition-drift support"
_CFN = "CloudFormation parameter Default: needs the template to use AWS::AccountId"
_RUNTIME = "runtime default in Python: derive from sts or the caller's ARN"
_DATA_GATE = "data_gate config: read vars.AWS_ACCOUNT_ID (data-gate.yml already masks it)"
_MIRROR = "test mirrors a source above; moves with it"
REMAINING: dict[str, str] = {
    **{
        f"infrastructure/lambdas/{name}/iam-policy.json": _IAM
        for name in (
            "alert-drain-dispatcher", "alert-drain-liveness-probe", "alpha-engine-alerts-forwarder",
            "arctic-migration-dispatcher", "backstop-telegram-notifier", "canary-replay-dispatcher",
            "collection-readiness-probe",
            "crypto-balances", "data-spot-dispatcher", "eod-backstop", "eod-precondition-probe",
            "eod-snapshot-existence-check", "expense-collector", "freshness-monitor",
            "overseer-backstop-responder", "overseer-dispatcher", "overseer-liveness-probe",
            "pipeline-watchdog", "preflight-sweep-dispatcher", "preopen-deploy-readiness-probe",
            "sf-telegram-notifier", "sf-watch-spot-dispatcher", "spot-interruption-recorder",
            "spot-orphan-reaper", "ssm-liveness-poller", "substrate-health-gate",
            "thinktank-spot-dispatcher", "weekly-coverage-sweep", "weekly-freshness-spot-dispatcher",
            "weekly-preflight", "weekly-run-scope",
        )
    },
    "infrastructure/lambdas/data-spot-dispatcher/sf-execution-iam-policy.json": _IAM,
    "infrastructure/lambdas/weekly-freshness-spot-dispatcher/sf-execution-iam-policy.json": _IAM,
    "infrastructure/step_function.json": _SF,
    "infrastructure/step_function_daily.json": _SF,
    "infrastructure/step_function_eod.json": _SF,
    "infrastructure/step_function_eod_reconcile.json": _SF,
    "infrastructure/cloudformation/alpha-engine-orchestration.yaml": _CFN,
    "data_gate/config/simulate_roles.generated.json": _DATA_GATE,
    "data_gate/config/writer_identities.yaml": _DATA_GATE,
    "data_gate/producers/executor_profile.py": _DATA_GATE,
    "data_gate/producers/trigger_observation.py": _DATA_GATE,
    "data_gate/producers/v1_data_stage.py": _DATA_GATE,
    "sf_preflight.py": _RUNTIME,
    "infrastructure/preflight_sweep.py": _RUNTIME,
    "infrastructure/eventbridge/check-drift.py": _RUNTIME,
    "infrastructure/step-functions/check-definition-drift.py": _RUNTIME,
    "infrastructure/step-functions/check-drift.py": _RUNTIME,
    "infrastructure/lambdas/eod-backstop/index.py": _RUNTIME,
    "infrastructure/lambdas/eod-snapshot-existence-check/index.py": _RUNTIME,
    "infrastructure/lambdas/overseer-backstop-responder/index.py": _RUNTIME,
    "infrastructure/lambdas/overseer-liveness-probe/index.py": _RUNTIME,
    "infrastructure/lambdas/pipeline-watchdog/index.py": _RUNTIME,
    "infrastructure/lambdas/preflight-sweep-dispatcher/index.py": _RUNTIME,
    "infrastructure/lambdas/preopen-deploy-readiness-probe/index.py": _RUNTIME,
    "infrastructure/lambdas/sf-telegram-notifier/floor_calibration.py": _RUNTIME,
    "scripts/run_arctic_migrations.py": _RUNTIME,
    "scripts/weekday_sf_rerun.py": _RUNTIME,
    "scripts/weekly_sf_recovery_metric.py": _RUNTIME,
    "scripts/weekly_sf_rerun.py": _RUNTIME,
    "scripts/weekly_sf_silence_deadman.py": _RUNTIME,
    "tests/test_executor_profile_producer.py": _MIRROR,
    "tests/test_sf_eod_precondition_probe_wiring.py": _MIRROR,
    "tests/test_sf_notifier_totality_wiring.py": _MIRROR,
    "tests/test_sf_sns_arn_single_source.py": _MIRROR,
    "tests/test_sf_weekly_cadence_wiring.py": _MIRROR,
    "tests/test_sf_weekly_exercise_chain_wiring.py": _MIRROR,
    "tests/test_weekly_sf_silence_deadman.py": _MIRROR,
}


def _is_placeholder(account_id: str) -> bool:
    return account_id in _DOCUMENTATION_IDS or len(set(account_id)) == 1


def _account_ids(text: str) -> set[str]:
    found: set[str] = set()
    for pattern in _PATTERNS:
        found.update(m.group(1) for m in pattern.finditer(text))
    return {account_id for account_id in found if not _is_placeholder(account_id)}


def _files_carrying_an_account_id() -> set[str]:
    listed = subprocess.run(
        ["git", "ls-files", "-z"], cwd=REPO, capture_output=True, text=True, check=True
    ).stdout
    carrying: set[str] = set()
    for rel in filter(None, listed.split("\0")):
        path = REPO / rel
        if not path.is_file():
            continue
        try:
            text = path.read_text(encoding="utf-8")
        except (UnicodeDecodeError, OSError):
            continue
        if _account_ids(text):
            carrying.add(rel)
    return carrying


@pytest.fixture(scope="module")
def carrying() -> set[str]:
    return _files_carrying_an_account_id()


def test_no_new_file_carries_an_aws_account_id(carrying: set[str]) -> None:
    new = sorted(carrying - REMAINING.keys())
    assert not new, (
        f"{len(new)} tracked file(s) carry a real AWS account id: {new}. This "
        "repository is public. Resolve the id at run time (deploy scripts: "
        "infrastructure/lambdas/_shared/account_id.sh; workflows: "
        "vars.AWS_ACCOUNT_ID) or use 123456789012 in tests and fixtures."
    )


def test_the_burndown_carries_no_stale_entries(carrying: set[str]) -> None:
    stale = sorted(REMAINING.keys() - carrying)
    assert not stale, f"no longer carry an account id; remove from REMAINING: {stale}"


# A made-up id, split so that this file does not match its own patterns.
_SAMPLE = "2109876" + "54321"


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        (f"arn:aws:iam::{_SAMPLE}:role/x", {_SAMPLE}),
        (f'ACCOUNT_ID="${{ACCOUNT_ID:-{_SAMPLE}}}"', {_SAMPLE}),
        (f'_ACCOUNT = "{_SAMPLE}"', {_SAMPLE}),
        (f"s3://b/AWSLogs/{_SAMPLE}/CloudTrail", {_SAMPLE}),
        ("arn:aws:sns:us-east-1:123456789012:topic", set()),
        ("arn:aws:states:us-east-1:111111111111:stateMachine:x", set()),
        (f'"startDate": {_SAMPLE}', set()),
    ],
)
def test_the_patterns_find_account_ids_and_skip_placeholders(text: str, expected: set[str]) -> None:
    assert _account_ids(text) == expected
