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
`aws sts get-caller-identity`); Python scripts call
`infrastructure/aws_account.py`; Lambdas read their own
`context.invoked_function_arn`; workflows read `vars.AWS_ACCOUNT_ID`; Step
Functions definitions carry a `${ACCOUNT_ID}` placeholder that
`infrastructure/sf_definitions.py render` fills at deploy; the CloudFormation
template uses `AWS::AccountId`.

`REMAINING` is a burndown, not an allowlist: files that still carry the id
because moving them needs a cross-repo change, each with the number of
literals it carries. A count may only shrink: a file whose count grows fails,
and so does one whose count fell without its entry following it.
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

# path -> (how many account ids it still carries, what moves it). Lower the
# count, or drop the entry, in the change that moves them: a count that grows
# fails (a new literal in a listed file), and so does one that shrinks without
# the entry following it, so the number always reads true.
_IAM = "IAM policy JSON: nous-ergon-ops iam check-drift.py reads it raw; render ${ACCOUNT_ID} there first"
_DATA_GATE = (
    "data_gate config: nous-ergon-ops tests/test_cross_repo_data_gate_simulate_grant.py pins the generated "
    "role ARNs to the literal account; that test must accept a rendered placeholder first"
)
REMAINING: dict[str, tuple[int, str]] = {
    "infrastructure/lambdas/alert-drain-dispatcher/iam-policy.json": (16, _IAM),
    "infrastructure/lambdas/alert-drain-liveness-probe/iam-policy.json": (7, _IAM),
    "infrastructure/lambdas/alpha-engine-alerts-forwarder/iam-policy.json": (1, _IAM),
    "infrastructure/lambdas/arctic-migration-dispatcher/iam-policy.json": (16, _IAM),
    "infrastructure/lambdas/backstop-telegram-notifier/iam-policy.json": (4, _IAM),
    "infrastructure/lambdas/canary-replay-dispatcher/iam-policy.json": (16, _IAM),
    "infrastructure/lambdas/collection-readiness-probe/iam-policy.json": (1, _IAM),
    "infrastructure/lambdas/crypto-balances/iam-policy.json": (1, _IAM),
    "infrastructure/lambdas/data-spot-dispatcher/iam-policy.json": (16, _IAM),
    "infrastructure/lambdas/data-spot-dispatcher/sf-execution-iam-policy.json": (2, _IAM),
    "infrastructure/lambdas/eod-backstop/iam-policy.json": (4, _IAM),
    "infrastructure/lambdas/eod-precondition-probe/iam-policy.json": (1, _IAM),
    "infrastructure/lambdas/eod-snapshot-existence-check/iam-policy.json": (2, _IAM),
    "infrastructure/lambdas/expense-collector/iam-policy.json": (13, _IAM),
    "infrastructure/lambdas/freshness-monitor/iam-policy.json": (14, _IAM),
    "infrastructure/lambdas/overseer-backstop-responder/iam-policy.json": (5, _IAM),
    "infrastructure/lambdas/overseer-dispatcher/iam-policy.json": (9, _IAM),
    "infrastructure/lambdas/overseer-liveness-probe/iam-policy.json": (33, _IAM),
    "infrastructure/lambdas/pipeline-watchdog/iam-policy.json": (16, _IAM),
    "infrastructure/lambdas/preflight-sweep-dispatcher/iam-policy.json": (5, _IAM),
    "infrastructure/lambdas/preopen-deploy-readiness-probe/iam-policy.json": (5, _IAM),
    "infrastructure/lambdas/sf-telegram-notifier/iam-policy.json": (14, _IAM),
    "infrastructure/lambdas/sf-watch-spot-dispatcher/iam-policy.json": (20, _IAM),
    "infrastructure/lambdas/spot-interruption-recorder/iam-policy.json": (1, _IAM),
    "infrastructure/lambdas/spot-orphan-reaper/iam-policy.json": (5, _IAM),
    "infrastructure/lambdas/ssm-liveness-poller/iam-policy.json": (1, _IAM),
    "infrastructure/lambdas/substrate-health-gate/iam-policy.json": (4, _IAM),
    "infrastructure/lambdas/thinktank-spot-dispatcher/iam-policy.json": (12, _IAM),
    "infrastructure/lambdas/weekly-coverage-sweep/iam-policy.json": (4, _IAM),
    "infrastructure/lambdas/weekly-freshness-spot-dispatcher/iam-policy.json": (13, _IAM),
    "infrastructure/lambdas/weekly-freshness-spot-dispatcher/sf-execution-iam-policy.json": (1, _IAM),
    "infrastructure/lambdas/weekly-preflight/iam-policy.json": (2, _IAM),
    "infrastructure/lambdas/weekly-run-scope/iam-policy.json": (3, _IAM),
    "data_gate/config/simulate_roles.generated.json": (4, _DATA_GATE),
    "data_gate/config/writer_identities.yaml": (1, _DATA_GATE),
}


def _is_placeholder(account_id: str) -> bool:
    return account_id in _DOCUMENTATION_IDS or len(set(account_id)) == 1


def _account_id_matches(text: str) -> dict[int, str]:
    """Offset -> account id, for every non-placeholder match (one per literal)."""
    found: dict[int, str] = {}
    for pattern in _PATTERNS:
        for m in pattern.finditer(text):
            if not _is_placeholder(m.group(1)):
                found[m.start(1)] = m.group(1)
    return found


def _account_ids(text: str) -> set[str]:
    return set(_account_id_matches(text).values())


def _files_carrying_an_account_id() -> dict[str, int]:
    """Tracked path -> how many account-id literals it carries (zero omitted)."""
    listed = subprocess.run(
        ["git", "ls-files", "-z"], cwd=REPO, capture_output=True, text=True, check=True
    ).stdout
    carrying: dict[str, int] = {}
    for rel in filter(None, listed.split("\0")):
        path = REPO / rel
        if not path.is_file():
            continue
        try:
            text = path.read_text(encoding="utf-8")
        except (UnicodeDecodeError, OSError):
            continue
        count = len(_account_id_matches(text))
        if count:
            carrying[rel] = count
    return carrying


@pytest.fixture(scope="module")
def carrying() -> dict[str, int]:
    return _files_carrying_an_account_id()


def test_no_new_file_carries_an_aws_account_id(carrying: dict[str, int]) -> None:
    new = sorted(carrying.keys() - REMAINING.keys())
    assert not new, (
        f"{len(new)} tracked file(s) carry a real AWS account id: {new}. This "
        "repository is public. Resolve the id at run time (deploy scripts: "
        "infrastructure/lambdas/_shared/account_id.sh; Python: "
        "infrastructure/aws_account.py; Lambdas: context.invoked_function_arn; "
        "workflows: vars.AWS_ACCOUNT_ID; Step Functions definitions: the "
        "${ACCOUNT_ID} placeholder) or use 123456789012 in tests and fixtures."
    )


def test_no_listed_file_gains_an_account_id(carrying: dict[str, int]) -> None:
    grown = {
        path: (REMAINING[path][0], count)
        for path, count in carrying.items()
        if path in REMAINING and count > REMAINING[path][0]
    }
    assert not grown, (
        f"account-id literals grew in listed file(s), (allowed, now): {grown}. "
        "REMAINING is a burndown: move the new literal out instead of raising the count."
    )


def test_the_burndown_carries_no_stale_entries(carrying: dict[str, int]) -> None:
    stale = {
        path: (allowed, carrying.get(path, 0))
        for path, (allowed, _) in REMAINING.items()
        if carrying.get(path, 0) < allowed
    }
    assert not stale, (
        f"carry fewer account ids than listed, (listed, now): {stale}. Lower the "
        "count in REMAINING, or remove the entry at zero."
    )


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
