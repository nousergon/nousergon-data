"""Every script a state machine runs from this checkout exists in it.

A Step Functions SSM state that runs `bash infrastructure/<x>.sh` after
`cd /home/ec2-user/alpha-engine-data` fails at run time, on the box, if the
script was deleted, and nothing in CI noticed. The v1 retirement
(nousergon-data-PR2667) deleted spot_rag_ingestion.sh and spot_data_weekly.sh
while ne-weekly-freshness-pipeline's RAGIngestion and DataPhase2 states still
ran them; review found two start paths that reached them before the states
were removed. This pins the class: for every definition, each script path
under this checkout (absolute, or relative after a `cd` into it) must exist.
Paths run from another repository's checkout are out of scope.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parent.parent
CHECKOUT = "/home/ec2-user/alpha-engine-data"
_DEFINITIONS = sorted((REPO / "infrastructure").glob("step_function*.json"))
_CD = re.compile(r"\bcd\s+(/home/ec2-user/[\w.-]+)")
_ABSOLUTE = re.compile(re.escape(CHECKOUT) + r"/([\w./-]+\.(?:sh|py))\b")
_RELATIVE = re.compile(r"(?<![\w/.-])((?:infrastructure|scripts)/[\w./-]+\.(?:sh|py))\b")


def _command_blobs(node: object) -> list[str]:
    """Every value under a `commands` / `commands.$` key, as one string each."""
    found: list[str] = []
    if isinstance(node, dict):
        for key, value in node.items():
            if key in ("commands", "commands.$"):
                found.append(json.dumps(value))
            elif key != "Comment":
                found.extend(_command_blobs(value))
    elif isinstance(node, list):
        for item in node:
            found.extend(_command_blobs(item))
    return found


def _checkout_paths(blob: str) -> set[str]:
    paths = set(_ABSOLUTE.findall(blob))
    cwd = None
    for part in re.split(r"(?=\bcd\s+/home/ec2-user/)", blob):
        match = _CD.match(part)
        if match:
            cwd = match.group(1)
        if cwd == CHECKOUT:
            paths.update(_RELATIVE.findall(part))
    return paths


def test_definitions_found() -> None:
    assert _DEFINITIONS, "no step_function*.json found; the glob is stale"


@pytest.mark.parametrize("definition", _DEFINITIONS, ids=lambda p: p.name)
def test_scripts_run_from_this_checkout_exist(definition: Path) -> None:
    blobs = _command_blobs(json.loads(definition.read_text()))
    missing = sorted(
        path for blob in blobs for path in _checkout_paths(blob) if not (REPO / path).is_file()
    )
    assert not missing, f"{definition.name} runs scripts this repository no longer has: {missing}"
