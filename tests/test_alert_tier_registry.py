"""Every alert class declares a delivery tier — alpha-engine-config-I6751.

These are the tests that make the tier field load-bearing rather than
decorative. The schema already REQUIRES `tier` on every row; these assert the
things a schema cannot:

* the published document is the shape `krepis.alert_tiers` reads,
* the producer/consumer string pair is one string pair,
* no row silently declares a tier that would route a genuinely-broken class
  into silence.
"""

from __future__ import annotations

import importlib.util
import json
from types import ModuleType
from typing import Any
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
import yaml

OVERSEER = Path(__file__).resolve().parents[1] / "infrastructure" / "overseer"
PLAYBOOKS = OVERSEER / "playbooks.yaml"

TIERS = {"page", "notify-silent", "tracked-only", "dynamic"}


@pytest.fixture(scope="module")
def publish_mod() -> ModuleType:
    """Load `publish_alert_tier_registry.py` as a module (no package init)."""
    spec = importlib.util.spec_from_file_location(
        "publish_alert_tier_registry", OVERSEER / "publish_alert_tier_registry.py",
    )
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _NoSuchKey(Exception):
    pass


def _fake_s3(
    get_object_side_effect: Any = None, get_object_return: Any = None,
) -> MagicMock:
    s3 = MagicMock()
    s3.exceptions.NoSuchKey = _NoSuchKey
    if get_object_side_effect is not None:
        s3.get_object.side_effect = get_object_side_effect
    else:
        s3.get_object.return_value = {
            "Body": MagicMock(read=lambda: json.dumps(get_object_return).encode())
        }
    return s3


@pytest.fixture(scope="module")
def rows() -> list[dict[str, Any]]:
    return yaml.safe_load(PLAYBOOKS.read_text())["alert_classes"]


def test_every_alert_class_declares_a_tier(rows: list[dict[str, Any]]) -> None:
    missing = [r["class"] for r in rows if "tier" not in r]
    assert missing == [], (
        "alert_classes rows with no `tier`: "
        f"{missing}. A row with no tier cannot be routed, so krepis.alert_tiers "
        "pages for it and records registry drift — loud, but not the intent."
    )
    bad = [(r["class"], r["tier"]) for r in rows if r["tier"] not in TIERS]
    assert bad == []


def test_dynamic_tier_is_only_used_where_severity_is_a_runtime_fact(rows: list[dict[str, Any]]) -> None:
    """`dynamic` says the seriousness varies with the observed facts.

    observability-policy.md 7.1 — derived where derivable. A row whose
    severities are a fixed single value has a derivable tier and must declare
    it, or `dynamic` becomes the shrug that puts severity back in charge.
    """
    offenders = [
        r["class"] for r in rows
        if r["tier"] == "dynamic" and len(set(r["severities"])) == 1
        and r["severities"][0] != "dynamic"
    ]
    assert offenders == [], (
        f"rows declaring tier: dynamic on a single fixed severity: {offenders}"
    )


#: observability-policy.md §7.2b (Brian, 2026-11-06): the chat carries four
#: classes only, and the class decides the tier. A row's tier that disagrees
#: with its chat class is the drift this table exists to catch.
CHAT_TIER = {
    "action": {"page"},
    "critical": {"page"},
    "order-book": {"notify-silent"},
    "pipelines": {"notify-silent"},
    "critical-only": {"dynamic"},
    "none": {"tracked-only"},
}


def test_every_alert_class_declares_its_chat_class_and_the_tier_follows(rows: list[dict[str, Any]]) -> None:
    """§7.2b: every row says which of the four chat classes it is, or `none`.

    This replaces the 2026-09 guard that refused a critical-only class at
    tracked-only. Severity no longer decides whether a message reaches the
    chat; the chat class does, and it is declared per row where review sees it.
    A critical that only the nightly sweep needs is `chat: none`, by name.
    The one exception is the email-digest row, which is not a chat sender.
    """
    missing = [r["class"] for r in rows if "chat" not in r]
    assert missing == [], f"rows with no chat class: {missing}"
    wrong = [
        (r["class"], r["chat"], r["tier"]) for r in rows
        if r["class"] != "fleet_email_digests"
        and r["tier"] not in CHAT_TIER.get(r["chat"], set())
    ]
    assert wrong == [], f"tier disagrees with chat class: {wrong}"


def test_the_daily_digests_are_the_only_scheduled_chat_messages(rows: list[dict[str, Any]]) -> None:
    """§7.2b: the order-book rows and the pipelines rows are the only
    notify-silent (non-email) rows; anything else there is a chat message
    outside the four classes. The v2 market open/close notices are order-book
    rows by Brian's explicit ask (alpha-engine-config-I12024), and so are the
    same-day session watchdog's restart / out-of-restarts notices that follow
    from them (same issue, Brian 2026-11-11)."""
    silent = sorted(r["class"] for r in rows
                    if r["tier"] == "notify-silent" and r["class"] != "fleet_email_digests")
    assert silent == sorted(["crucible_v2_daily_notice", "crucible_v2_morning_report",
                             "crucible_v2_market_open_close",
                             "crucible_v2_session_watchdog",
                             "data_collection_daily_report", "sf_completion_telegram"])


def test_page_after_consecutive_is_a_positive_integer(rows: list[dict[str, Any]]) -> None:
    for r in rows:
        if "page_after_consecutive" in r:
            assert isinstance(r["page_after_consecutive"], int)
            assert r["page_after_consecutive"] >= 1
            assert r["tier"] in ("page", "dynamic"), (
                f"{r['class']}: a consecutive-detection gate on a non-paging "
                f"tier does nothing"
            )


def test_published_document_matches_the_consumer_contract() -> None:
    """The producer and `krepis.alert_tiers` resolve ONE bucket/object pair."""
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "publish_alert_tier_registry", OVERSEER / "publish_alert_tier_registry.py",
    )
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    doc = mod.build_document()
    assert doc["schema_version"] == 1
    assert doc["source_digest"].startswith("sha256:")
    assert len(doc["entries"]) == len(
        yaml.safe_load(PLAYBOOKS.read_text())["alert_classes"]
    )
    for entry in doc["entries"]:
        assert set(entry) <= {
            "class", "source", "tier", "severities", "page_after_consecutive",
            "episode_overrides",
        }
        assert entry["tier"] in TIERS

    # Serialisable exactly as published — a document that cannot round-trip
    # through JSON reaches the consumer as a registry-unavailable fail-upward.
    json.loads(json.dumps(doc))

    # The consumer contract, asserted as LITERALS rather than by importing
    # krepis. The installed krepis on any given runner may predate the
    # consumer (this repo does not pin it in lockstep), and an
    # `importorskip` that skips is a contract test that never ran — which is
    # how a producer and its consumer drift apart while CI is green.
    assert mod.REGISTRY_BUCKET == "alpha-engine-research"
    assert mod.REGISTRY_OBJECT == "overseer/alert_tier_registry.json"
    assert mod.SCHEMA_VERSION == 1

    krepis_tiers = pytest.importorskip("krepis.alert_tiers")
    if hasattr(krepis_tiers, "REGISTRY_BUCKET"):
        assert mod.REGISTRY_BUCKET == krepis_tiers.REGISTRY_BUCKET
        assert mod.REGISTRY_OBJECT == krepis_tiers.REGISTRY_OBJECT
        assert mod.SCHEMA_VERSION == krepis_tiers.SUPPORTED_SCHEMA_VERSION


def test_muted_topics_block_is_published(publish_mod: ModuleType) -> None:
    """alpha-engine-config-I10382 — the declared muted-sibling map.

    krepis reads this key off the SAME published document as `entries`
    rather than a hand-kept `<topic>-muted` name convention
    (`alpha-engine-config-I10121` class). Assert the shape the consumer
    parses: a dict of topic name -> muted sibling name or `None`.
    """
    doc = publish_mod.build_document()
    assert "muted_topics" in doc
    muted = doc["muted_topics"]
    assert isinstance(muted, dict)
    # The three topics measured 2026-09-09 to carry an unfiltered email
    # subscription must all have a row — `None` is a legitimate value (no
    # sibling yet), a MISSING key is not (indistinguishable from a registry
    # that was never taught about the topic at all).
    for topic in (
        "alpha-engine-alerts", "crucible-v2-pages", "alpha-engine-alarm-backstop",
    ):
        assert topic in muted, f"muted_topics is missing a row for {topic!r}"
    for topic, sibling in muted.items():
        assert isinstance(topic, str) and topic
        assert sibling is None or (isinstance(sibling, str) and sibling)
        if sibling is not None:
            assert sibling != topic, f"{topic!r} cannot be its own muted sibling"
    # Serialisable exactly as published, same as the rest of the document.
    json.loads(json.dumps(doc))


def test_crucible_v2_pages_has_a_declared_muted_sibling(publish_mod: ModuleType) -> None:
    """Closes-when clause of alpha-engine-config-I10382: a tracked-only
    emission passing `sns_topic_arn` for `crucible-v2-pages` must resolve a
    zero-subscriber sibling through this registry, not a name guess."""
    doc = publish_mod.build_document()
    assert doc["muted_topics"]["crucible-v2-pages"] == "crucible-v2-pages-muted"


def test_heartbeat_republishes_on_a_clean_compare(publish_mod: ModuleType) -> None:
    """alpha-engine-config-I10710: a clean compare must WRITE, not just read.

    The schedule arm's freshness SLA is derived from its own daily cadence,
    so a healthy, unchanged day must still move `LastModified` — otherwise
    the SLA pages CRITICAL on the artifact's normal, correct state.
    """
    document = publish_mod.build_document()
    s3 = _fake_s3(get_object_return=document)
    with patch.object(publish_mod.boto3, "client", return_value=s3):
        code = publish_mod.heartbeat(bucket="b", obj="k")
    assert code == 0
    assert s3.put_object.call_count == 1, (
        "a clean compare did not re-publish — LastModified would not move"
    )
    assert s3.get_object.call_count == 2, (
        "expected one read for the compare and one read-back inside publish()"
    )


def test_heartbeat_fails_loud_and_does_not_overwrite_real_drift(publish_mod: ModuleType) -> None:
    """A genuine out-of-band mismatch must still fail — and never get papered
    over by an unconditional republish, or the drift arm's one guarantee
    (alpha-engine-config-I6751) is gone."""
    drifted = {"source_digest": "sha256:not-the-repo"}
    s3 = _fake_s3(get_object_return=drifted)
    with patch.object(publish_mod.boto3, "client", return_value=s3):
        code = publish_mod.heartbeat(bucket="b", obj="k")
    assert code == 1
    assert s3.put_object.call_count == 0, (
        "drift must never be silently overwritten by the heartbeat"
    )


def test_heartbeat_fails_loud_on_a_missing_object(publish_mod: ModuleType) -> None:
    s3 = _fake_s3()
    s3.get_object.side_effect = _NoSuchKey
    with patch.object(publish_mod.boto3, "client", return_value=s3):
        code = publish_mod.heartbeat(bucket="b", obj="k")
    assert code == 1
    assert s3.put_object.call_count == 0


def test_a_tracked_only_row_still_declares_an_intake_or_a_reason(rows: list[dict[str, Any]]) -> None:
    """Suppression is a delivery decision, never a recording one (7.2a).

    A tracked-only row whose intake is `none` AND which carries no
    operator_reason / migration_issue would be suppressed on the channel and
    invisible to the response plane — the exact trade the policy forbids.
    """
    offenders = [
        r["class"] for r in rows
        if r["tier"] == "tracked-only" and r["intake"] == "none"
        and not (r.get("operator_reason") or r.get("migration_issue"))
    ]
    assert offenders == [], (
        f"tracked-only rows that are also drain-blind with no declaration: "
        f"{offenders}"
    )


def test_measured_producer_failure_streak_pages_without_another_detection_gate(rows):
    matches = [row for row in rows if row["source"] == "sweep-producer-failure"]
    assert len(matches) == 1
    row = matches[0]
    assert row["severities"] == ["critical"]
    assert row["tier"] == "page"
    assert row["chat"] == "critical"
    assert row["intake"] == "bus"
    assert row["response"] == "drain-queue"
    assert row.get("page_after_consecutive", 1) == 1
