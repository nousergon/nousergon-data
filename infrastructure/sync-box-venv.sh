#!/usr/bin/env bash
# Converge a box venv to the `box` extra in pyproject.toml, then prove it can
# import the job. Runs before every metron-intraday tick (ExecStartPre) and from
# install-metron-intraday.sh.
#
#   sync-box-venv.sh <venv_dir> <module>...
#
# WHY (nousergon/strategy#255, and alpha-engine-config#11196 before it). The
# box's checkout is advanced by a puller on every merge; the venv the unit runs
# was installed by hand, once. On 2026-12-23 21:46Z nousergon-data#2658 merged a
# top-level `from nousergon_lib.run_identity import ...` into run_units.py. The
# checkout moved, .venv-intraday's older nousergon-lib did not, and every tick
# from 21:50Z died on import before it could write a run record, until a hand
# `pip install` 29 hours later. Code and dependencies had two deploy paths, and
# only one of them ran.
#
# The fix is that the dependencies move with the code: the declaration is read
# from the same checkout the job runs from, on every tick. It is the `box` extra,
# the one list of what this job imports. CI installs exactly that list in an
# empty environment and imports the job's whole closure from it
# (collectors/box_release_check.py), so a change that needs a new package or a
# newer nousergon-lib cannot merge without the list changing too.
#
# Cheap when nothing changed: one interpreter start and a hash compare. pip runs
# only when the declared list (or the interpreter) differs from the stamp, and
# the stamp is written only after the import check passes, so a failed install
# is retried on the next tick rather than recorded as done. Measured 2026-12-25:
# a full install of the extra into an empty python3.12 venv peaked at 158 MB RSS
# and took 18 s, inside the unit's MemoryHigh=260M and TimeoutStartSec=300.
set -euo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
VENV_DIR="${1:?usage: sync-box-venv.sh <venv_dir> <module>...}"
shift
if [ "$#" -eq 0 ]; then
    echo "usage: sync-box-venv.sh <venv_dir> <module>..." >&2
    exit 2
fi
PY="${VENV_DIR}/bin/python"
STAMP="${VENV_DIR}/.box-extra.sha256"

log() { echo "sync-box-venv: venv=${VENV_DIR} $*"; }

# One converger per venv. The installer runs on merge while the timer ticks every
# five minutes, and a merge that changes the extra is exactly when both see a new
# hash; two pip runs in one venv can leave a package half written. Everything
# below, the stamp read included, runs under this lock. The unit's
# TimeoutStartSec bounds the wait.
exec 9>"${VENV_DIR}.lock"
flock 9

# requirements.txt pins numpy>=2.4.6 (Python 3.11+), and the box's default
# python3 is 3.9: a venv on an older interpreter cannot be repaired by wheels.
if [ ! -x "$PY" ] || ! "$PY" -c 'import sys; sys.exit(sys.version_info < (3, 11))'; then
    command -v python3.12 >/dev/null || {
        log "outcome=failed reason=no_python3.12"
        echo "FATAL: python3.12 not found; the box extra needs Python 3.11+ (numpy>=2.4.6)." >&2
        exit 1
    }
    log "step=create interpreter=python3.12"
    rm -rf "$VENV_DIR"
    python3.12 -m venv "$VENV_DIR"
fi

DECLARED="$("$PY" -I -c '
import sys, tomllib
with open(sys.argv[1], "rb") as f:
    print("\n".join(tomllib.load(f)["project"]["optional-dependencies"]["box"]))
' "${REPO_DIR}/pyproject.toml")"
WANT="$( { printf '%s\n' "$DECLARED"; "$PY" -V; } | sha256sum | cut -d' ' -f1)"

if [ -f "$STAMP" ] && [ "$(cat "$STAMP")" = "$WANT" ]; then
    log "outcome=current stamp=${WANT:0:12}"
    exit 0
fi

log "step=install stamp=${WANT:0:12}"
REQS="$(mktemp)"
trap 'rm -f "$REQS"' EXIT
printf '%s\n' "$DECLARED" > "$REQS"
"${VENV_DIR}/bin/pip" install -q --no-cache-dir --disable-pip-version-check -r "$REQS"

# Import everything the job can reach, the way CI checks the release: a missing
# package must fail here, not inside a handler that only logs.
if ! (cd "$REPO_DIR" && "$PY" -c '
import sys
from collectors.box_release_check import import_everything
import_everything(tuple(sys.argv[1:]))
' "$@"); then
    log "outcome=failed reason=import_check"
    echo "FATAL: ${PY} cannot import $* after installing the box extra." >&2
    exit 1
fi

printf '%s\n' "$WANT" > "$STAMP"
log "outcome=installed stamp=${WANT:0:12}"
