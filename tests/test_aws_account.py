"""infrastructure/aws_account.py: the run-time account id (nousergon/strategy#221).

The failure this prevents: an ARN built on an empty or malformed account. It
names a resource that does not exist, so a drift check reads "missing" and a
list call reads "nothing running", both quietly wrong.
"""

from __future__ import annotations

import subprocess

import pytest

from infrastructure import aws_account


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    monkeypatch.delenv("ACCOUNT_ID", raising=False)
    monkeypatch.delenv("AWS_ACCOUNT_ID", raising=False)
    aws_account.account_id.cache_clear()
    yield
    aws_account.account_id.cache_clear()


def test_the_environment_wins_over_sts(monkeypatch):
    monkeypatch.setenv("AWS_ACCOUNT_ID", "123456789012")
    monkeypatch.setattr(subprocess, "run", lambda *a, **k: pytest.fail("sts must not be asked"))
    assert aws_account.account_id() == "123456789012"


@pytest.mark.parametrize(("rc", "stdout"), [(0, "None\n"), (0, ""), (255, "")])
def test_an_unusable_sts_answer_raises(monkeypatch, rc, stdout):
    result = subprocess.CompletedProcess([], rc, stdout=stdout, stderr="no credentials")
    monkeypatch.setattr(aws_account.subprocess, "run", lambda *a, **k: result)
    with pytest.raises(aws_account.AccountIdUnresolved):
        aws_account.account_id()
