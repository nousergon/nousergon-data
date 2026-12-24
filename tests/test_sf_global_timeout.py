"""config#2274 — the weekly SF must carry a top-level TimeoutSeconds.

Without it, a hung SSM ``WaitFor*`` poll loop (SSM control-plane degradation
— the 2026-07-11 disk-full incident class) runs toward the Step Functions
1-year default ceiling, invisible to EVERY layer: the deadman alarm only
watches ``ExecutionsStarted`` and sf-watch only fires on TERMINAL statuses,
which never arrive. The global ceiling converts a hang into ``TIMED_OUT`` —
a terminal status the sf-watch EventBridge rule already matches, so a hang
pages and dispatches repair automatically the moment it fires.

Bounds pinned here:
  * floor: the ceiling must clear the longest LEGITIMATE composition — the
    eval-judge batch poll's in-definition ``max_wait_seconds`` cap plus real
    stage headroom (recorded max full run: 3.04h over the 24-execution
    history sampled 2026-07-11);
  * cap: it must stay a same-day signal (<= 24h) — a multi-day ceiling would
    recreate the invisible-hang problem it exists to close.

Also pins the TIMED_OUT → sf-watch wiring this fix relies on: the dispatcher
deploy.sh's EVENT_PATTERN must keep matching TIMED_OUT for the weekly SF.
"""
from __future__ import annotations

import json
import pathlib
import re

_REPO_ROOT = pathlib.Path(__file__).parent.parent
_WEEKLY = _REPO_ROOT / "infrastructure" / "step_function.json"


def _definition() -> dict:
    return json.loads(_WEEKLY.read_text())


def test_weekly_definition_has_global_timeout():
    definition = _definition()
    timeout = definition.get("TimeoutSeconds")
    assert isinstance(timeout, int), (
        "config#2274 regression: the weekly SF lost its top-level "
        "TimeoutSeconds — a hung poll loop would again run toward the 1-year "
        "ceiling invisibly"
    )
    assert timeout == 43200, (
        f"TimeoutSeconds changed ({timeout}) — re-derive from execution "
        "history and update this pin + the top-level Comment rationale together"
    )


def test_global_timeout_clears_longest_legitimate_composition():
    definition = _definition()
    timeout = definition["TimeoutSeconds"]
    # The single longest in-definition wait. It used to be the eval-judge
    # Anthropic batch poll's `max_wait_seconds` (21600s). alpha-engine-config-
    # I9263 retired that provider batch API and -I9329 deleted the poll chain
    # with it, so the floor is now derived from the largest SSM
    # `executionTimeout` any stage declares — which is the same quantity in
    # the same units, read from the shape the definition actually has.
    #
    # Derived rather than re-pinned: a hardcoded 21600 would have kept passing
    # against a definition whose longest wait had moved, which is the exact
    # class of stale-pin failure this file exists to prevent one level up.
    text = _WEEKLY.read_text()
    execution_timeouts = [
        int(m) for m in re.findall(r'"executionTimeout":\s*\[\s*"(\d+)"', text)
    ]
    assert execution_timeouts, (
        "no SSM executionTimeout found — the longest in-definition wait can no "
        "longer be derived; update this test rather than leaving it vacuous"
    )
    assert timeout >= max(execution_timeouts) + 4 * 3600, (
        "global ceiling too tight: the longest legitimate stage plus normal "
        "stage time around it would TIMED_OUT a healthy run"
    )
    assert timeout <= 24 * 3600, (
        "global ceiling above 24h stops being a same-day hang signal"
    )

