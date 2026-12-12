"""Lock alert-class rows to the source and severity their producers emit.

alpha-engine-config-I15911. stage-watch, router-canary, and gen-reply-failed
were arriving with ``registry_drift: true``. The rows live in
``playbooks.yaml``; this test fails if any of those sources loses its row or
the row's ``severities`` stop matching the literal the producer publishes.

nous-ergon-ops branch ``grok/aec15911-alert-class-rows`` (``a189a91b``) locks
the other half, in ``tests/test_alert_emit_registry_contract.py``: it reads the
producer files and asserts the source and severity literals for stage-watch
and gen-reply-failed. It does not read this registry, and it does not assert
router-canary (that emitter is outside that repo). This test does not read
those producer files. The two agree on the literals they both name.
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
    "gen-reply-failed": {
        "class": "gen_reply_failed",
        "severities": ["critical"],
        "tier": "tracked-only",
        "chat": "none",
    },
}


def test_emit_sources_keep_a_row_matching_how_they_publish() -> None:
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
