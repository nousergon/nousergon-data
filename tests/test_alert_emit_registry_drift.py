"""Lock alert-class rows to the source and severity their producers emit.

alpha-engine-config-I15911. stage-watch and router-canary were arriving with
``registry_drift: true``. The rows live in ``playbooks.yaml``; this test fails
if either source loses its row or the row's ``severities`` stop matching the
literal the producer publishes.

nous-ergon-ops branch ``grok/aec15911-alert-class-rows`` (``a189a91b``) locks
the other half, in ``tests/test_alert_emit_registry_contract.py``: it reads the
producer files and asserts the source and severity literals. It does not read
this registry. This test does not read those producer files. The two agree on
the literals; neither one re-checks the other's file.

``gen-reply-failed`` is not locked here. Its producer publishes
``severity="critical"`` with ``REPLY_SOURCE = "gen-reply-failed"`` (the same
ops contract test). A row whose ``severities`` said ``error`` would not match
that emit. A row whose ``severities`` is ``[critical]`` and which posts to
chat is ``tier: page`` (``chat: critical`` or ``chat: action``) or
``tier: dynamic`` with ``chat: critical-only``, and dynamic resolves
critical to page. The only non-paging chats are the daily digests
(``notify-silent`` with ``order-book`` or ``pipelines``). No row is declared
until that conflict is ruled.
"""

from __future__ import annotations

from pathlib import Path

import yaml

PLAYBOOKS = (
    Path(__file__).resolve().parents[1] / "infrastructure" / "overseer" / "playbooks.yaml"
)

# Source -> the emit literal and the delivery decision already ruled.
# severities must stay equal to how the producer publishes.
EXPECTED = {
    "stage-watch": {
        "class": "stage_watch",
        "severities": ["error"],
        "tier": "tracked-only",
        "chat": "none",
    },
    "router-canary": {
        "class": "router_canary",
        "severities": ["error"],
        "tier": "tracked-only",
        "chat": "none",
    },
}


def test_stage_watch_and_router_canary_rows_match_how_they_emit() -> None:
    rows = yaml.safe_load(PLAYBOOKS.read_text())["alert_classes"]
    by_source: dict[str, list[dict]] = {}
    for row in rows:
        by_source.setdefault(row["source"], []).append(row)

    for source, expect in EXPECTED.items():
        matches = by_source.get(source, [])
        assert len(matches) == 1, (
            f"{source!r}: expected exactly one alert_classes row, got {len(matches)}"
        )
        row = matches[0]
        assert row["class"] == expect["class"]
        assert row["severities"] == expect["severities"], (
            f"{source!r} severities {row['severities']!r} drifted from the emit "
            f"{expect['severities']!r}"
        )
        assert row["tier"] == expect["tier"]
        assert row["chat"] == expect["chat"]
