"""The AWS account id, resolved at run time and never committed (nousergon/strategy#221).

This repository is public, so no file in it names the account. This is the
Python counterpart of ``infrastructure/lambdas/_shared/account_id.sh``, with
the same order:

1. ``ACCOUNT_ID``, when the caller already knows it (deploy scripts export it);
2. ``AWS_ACCOUNT_ID``, which workflows set from ``vars.AWS_ACCOUNT_ID``;
3. ``aws sts get-caller-identity`` under the ambient credentials. It needs no
   IAM grant, and it uses the CLI rather than boto3 because the drift checkers
   run on runners where boto3 is not installed.

The answer must be twelve digits, or this raises: an ARN built on an empty or
wrong account would query a resource that does not exist and read as missing.

Lambdas do not import this. They read their own account from
``context.invoked_function_arn``, which costs no call.
"""

from __future__ import annotations

import functools
import os
import re
import subprocess

_ACCOUNT_RE = re.compile(r"^\d{12}$")


class AccountIdUnresolved(RuntimeError):
    """No twelve-digit account id came from the environment or from sts."""


@functools.cache
def account_id() -> str:
    """The twelve-digit account id of the caller. Cached for the process."""
    for var in ("ACCOUNT_ID", "AWS_ACCOUNT_ID"):
        value = os.environ.get(var, "").strip()
        if value:
            return _checked(value, f"${var}")
    try:
        result = subprocess.run(
            ["aws", "sts", "get-caller-identity", "--query", "Account", "--output", "text"],
            capture_output=True,
            text=True,
            check=False,
            timeout=60,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise AccountIdUnresolved(f"aws sts get-caller-identity could not run: {exc}") from exc
    if result.returncode != 0:
        raise AccountIdUnresolved(
            f"aws sts get-caller-identity failed (rc={result.returncode}): {result.stderr.strip()}"
        )
    return _checked(result.stdout.strip(), "aws sts get-caller-identity")


def _checked(value: str, source: str) -> str:
    if not _ACCOUNT_RE.match(value):
        raise AccountIdUnresolved(f"{source} returned {value!r}, not a twelve-digit account id")
    return value
