"""An `aws ssm send-command --comment` longer than 100 characters is rejected.

SSM refuses the whole command (ValidationException, length <= 100), so the
deploy step never reaches the box. nousergon-data-PR2681 lengthened the
daily-news unit refresh comment past the limit with the 40-character commit
sha appended, and its first deploy on main failed. This pins every literal
`--comment` in the workflows and shell scripts at its worst-case expanded
length: `${{ github.sha }}` counts as 40 characters, any other expression as
the 100 it could fill, so an unbounded expression fails here too.
"""

from __future__ import annotations

import re
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
SSM_COMMENT_LIMIT = 100
_COMMENT = re.compile(r"--comment[ =]\"([^\"]*)\"")
_EXPR = re.compile(r"\$\{\{\s*([^}]*?)\s*\}\}")


def _sources() -> list[Path]:
    paths = sorted((REPO / ".github" / "workflows").glob("*.y*ml"))
    paths += sorted((REPO / "infrastructure").rglob("*.sh"))
    return paths


def _worst_case(comment: str) -> int:
    def width(match: re.Match[str]) -> str:
        return "x" * (40 if match.group(1) == "github.sha" else SSM_COMMENT_LIMIT)

    return len(_EXPR.sub(width, comment))


def test_send_command_comments_fit_ssm_limit() -> None:
    found = 0
    too_long = []
    for path in _sources():
        text = path.read_text()
        if "send-command" not in text:
            continue
        for match in _COMMENT.finditer(text):
            found += 1
            length = _worst_case(match.group(1))
            if length > SSM_COMMENT_LIMIT:
                too_long.append(f"{path.relative_to(REPO)}: {length} chars: {match.group(1)}")
    assert found, "no send-command --comment found; the scan pattern is stale"
    assert not too_long, "\n".join(too_long)
