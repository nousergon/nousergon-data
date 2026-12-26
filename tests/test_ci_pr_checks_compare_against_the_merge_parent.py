"""PR checks that diff against the base must use the merge ref's own base.

Failure class: ``ci.yml`` fetched the base branch fresh and diffed it with the
checked-out merge ref. When main moved during the run (several merges in a
row), files other PRs had just changed looked like this PR's, so the annotation
check failed PRs on files they never touched (nousergon-data#2687, 2026-12-26).
The merge ref's first parent is the base it was built on; diff against that.
"""

from __future__ import annotations

import re
from pathlib import Path

_WORKFLOWS = Path(__file__).resolve().parents[1] / ".github" / "workflows"


def test_no_pr_check_diffs_against_a_fresh_fetch_of_the_base() -> None:
    offenders = [
        f"{wf.name}: {line.strip()}"
        for wf in sorted(_WORKFLOWS.glob("*.y*ml"))
        for line in wf.read_text().splitlines()
        if re.search(r"git (diff|show|cat-file)\b.*FETCH_HEAD", line)
    ]
    assert not offenders, offenders


def test_the_type_check_step_uses_the_merge_parent() -> None:
    ci = (_WORKFLOWS / "ci.yml").read_text()
    assert "base=$(git rev-parse HEAD^1)" in ci
    assert 'git diff --name-only --diff-filter=AMR "${base}" HEAD' in ci
