"""metron-intraday's venv must move with the code it runs (nousergon/strategy#255).

On 2026-12-23 21:46Z nousergon-data#2658 added a top-level
``from nousergon_lib.run_identity import CODE_SHA_ENV, REAL_SHA_RE`` to
run_units.py. The box's puller moved the checkout within minutes;
``.venv-intraday`` had been installed by hand, once, and kept its older
nousergon-lib. Every five-minute tick from 21:50Z died on import before it
could write a run record, through the whole 12-24 session, until a hand
``pip install`` 29 hours later. Code had a deploy path and the dependencies
had none.

These tests pin the fix: before every tick the unit converges its venv to the
``box`` extra in the checkout's own pyproject.toml, and refuses to start the job
if the result cannot import it. The helper is run for real against a stand-in
venv whose ``pip`` only records its calls.
"""

import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).parent.parent
UNIT = (ROOT / "infrastructure" / "systemd" / "metron-intraday.service").read_text()
HELPER = ROOT / "infrastructure" / "sync-box-venv.sh"

PYPROJECT = """\
[project]
name = "stand-in"
[project.optional-dependencies]
box = [{deps}]
"""


def _directive(name: str) -> str:
    m = re.search(rf"^{name}=(.+)$", UNIT, re.MULTILINE)
    assert m, f"metron-intraday.service has no {name}="
    return m.group(1).strip()


def test_every_tick_converges_the_venv_the_job_runs_on():
    """The venv the job imports from is the venv converged before it starts."""
    venv = _directive("ExecStart").split()[0].removesuffix("/bin/python")
    pre = _directive("ExecStartPre")
    assert "infrastructure/sync-box-venv.sh" in pre
    assert f" {venv} " in f" {pre} ", (
        f"ExecStartPre converges a different venv than ExecStart runs ({venv})"
    )
    assert "collectors.metron_market_data" in pre


@pytest.fixture
def box(tmp_path: Path) -> dict:
    """A checkout holding the real helper, a stand-in pyproject and import check,
    and a venv whose python is this interpreter and whose pip records calls."""
    repo = tmp_path / "repo"
    (repo / "infrastructure").mkdir(parents=True)
    shutil.copy(HELPER, repo / "infrastructure" / HELPER.name)
    (repo / "pyproject.toml").write_text(PYPROJECT.format(deps='"nousergon-lib==1.0"'))
    (repo / "collectors").mkdir()
    (repo / "collectors" / "__init__.py").write_text("")
    (repo / "collectors" / "box_release_check.py").write_text(
        "import importlib\n"
        "def import_everything(roots):\n"
        "    for name in roots:\n"
        "        importlib.import_module(name)\n"
    )
    venv = tmp_path / "venv"
    (venv / "bin").mkdir(parents=True)
    (venv / "bin" / "python").symlink_to(sys.executable)
    calls, reqs = tmp_path / "pip-calls", tmp_path / "pip-requirements"
    pip = venv / "bin" / "pip"
    pip.write_text(
        "#!/usr/bin/env bash\n"
        f'echo "$*" >> "{calls}"\n'
        f'while [ $# -gt 0 ]; do [ "$1" = -r ] && cat "$2" >> "{reqs}"; shift; done\n'
    )
    pip.chmod(0o755)
    return {"repo": repo, "venv": venv, "calls": calls, "reqs": reqs}


def _sync(box: dict, *modules: str) -> subprocess.CompletedProcess:
    env = {k: v for k, v in os.environ.items() if not k.startswith(("AWS_", "TELEGRAM_"))}
    return subprocess.run(
        ["bash", str(box["repo"] / "infrastructure" / HELPER.name), str(box["venv"]), *modules],
        capture_output=True, text=True, env=env, check=False,
    )


def _pip_runs(box: dict) -> int:
    return len(box["calls"].read_text().splitlines()) if box["calls"].exists() else 0


def test_a_dependency_bump_reaches_the_venv_on_the_next_tick(box):
    """#2658's shape: the checkout moves to code that needs a newer library. The
    next tick must install it; an unchanged declaration must not run pip."""
    first = _sync(box, "json")
    assert first.returncode == 0, first.stderr
    assert "outcome=installed" in first.stdout
    assert _pip_runs(box) == 1

    again = _sync(box, "json")
    assert again.returncode == 0, again.stderr
    assert "outcome=current" in again.stdout
    assert _pip_runs(box) == 1

    (box["repo"] / "pyproject.toml").write_text(PYPROJECT.format(deps='"nousergon-lib==2.0"'))
    bumped = _sync(box, "json")
    assert bumped.returncode == 0, bumped.stderr
    assert _pip_runs(box) == 2
    assert box["reqs"].read_text().splitlines()[-1] == "nousergon-lib==2.0"


def test_a_venv_that_cannot_import_the_job_stops_the_tick_and_retries(box):
    """A failed install must fail the unit, and must not be recorded as done:
    the next tick installs again instead of trusting a broken venv."""
    failed = _sync(box, "no_such_module_strategy_255")
    assert failed.returncode != 0
    assert "outcome=failed reason=import_check" in failed.stdout

    retried = _sync(box, "json")
    assert retried.returncode == 0, retried.stderr
    assert _pip_runs(box) == 2


def test_a_second_converger_waits_instead_of_running_pip_alongside(box):
    """The merge-time installer and the five-minute tick can converge the same
    venv at once. The second must wait for the first, stamp read included, so two
    pip runs never write one venv together."""
    import fcntl

    assert _sync(box, "json").returncode == 0
    with open(f"{box['venv']}.lock", "w") as held:
        fcntl.flock(held, fcntl.LOCK_EX)
        env = {k: v for k, v in os.environ.items() if not k.startswith(("AWS_", "TELEGRAM_"))}
        waiting = subprocess.Popen(
            ["bash", str(box["repo"] / "infrastructure" / HELPER.name), str(box["venv"]), "json"],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env,
        )
        try:
            waiting.wait(timeout=2)
            raise AssertionError("the helper ran while another converger held the lock")
        except subprocess.TimeoutExpired:
            pass
    out, err = waiting.communicate(timeout=30)
    assert waiting.returncode == 0, err
    assert "outcome=current" in out
