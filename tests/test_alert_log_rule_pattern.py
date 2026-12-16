"""The durable alert log archives email alerts and CloudWatch alarm events too.

Measured 2026-12-14 16:00Z to 12-16 16:00Z: all 592 rows in ops/alerts/v1/ carried
EventBridge source nousergon.krepis. Alert mail that never went through
krepis.alerts.publish (Step Functions sns:publish states, raw boto3 SNS calls,
CloudWatch alarm actions and AWS Budgets subscribers) reached the SNS forwarder,
which republishes it on the nousergon-alerts bus as nousergon.sns-forwarder with
detail-type nousergon.alert.v1. Alarms also reach the bus as native
CloudWatch Alarm State Change events. The one writer to s3://alpha-engine-research/
ops/alerts/v1/ is AlertLogRule -> Firehose nousergon-alert-log; its event pattern
must admit all three sources.
"""

from __future__ import annotations

from pathlib import Path

import yaml

CFN = Path(__file__).resolve().parents[1] / "infrastructure" / "cloudformation" / "alpha-engine-orchestration.yaml"


class _CfnLoader(yaml.SafeLoader):
    """SafeLoader that reads CloudFormation short-form tags as plain values."""


def _any_tag(loader: yaml.SafeLoader, _suffix: str, node: yaml.Node) -> object:
    if isinstance(node, yaml.ScalarNode):
        return loader.construct_scalar(node)
    if isinstance(node, yaml.SequenceNode):
        return loader.construct_sequence(node)
    return loader.construct_mapping(node)


_CfnLoader.add_multi_constructor("!", _any_tag)


def _pattern_matches(pattern: dict, event: dict) -> bool:
    for key, allowed in pattern.items():
        if key == "$or":
            return any(_pattern_matches(branch, event) for branch in allowed)
        value = event.get(key)
        values = allowed if isinstance(allowed, list) else [allowed]
        if value not in values:
            return False
    return True


def _resources() -> dict:
    template = yaml.load(CFN.read_text(encoding="utf-8"), Loader=_CfnLoader)
    return template.get("Resources") or {}


def test_alert_log_rule_archives_krepis_forwarder_and_cloudwatch_alarm_events() -> None:
    resources = _resources()
    rule = resources["AlertLogRule"]["Properties"]
    pattern = rule["EventPattern"]
    assert rule["EventBusName"] == "nousergon-alerts"
    assert rule["Targets"] == [{"Id": "nousergon-alert-log",
                                "Arn": "AlertLogDeliveryStream.Arn",
                                "RoleArn": "EventBridgeSfnRoleArn"}]
    events = [
        {"source": "nousergon.krepis", "detail-type": "nousergon.alert.v1"},
        {"source": "nousergon.sns-forwarder", "detail-type": "nousergon.alert.v1"},
        {"source": "aws.cloudwatch", "detail-type": "CloudWatch Alarm State Change"},
    ]
    for event in events:
        assert _pattern_matches(pattern, event), f"AlertLogRule pattern drops {event}"


def test_the_replay_archive_keeps_the_same_population() -> None:
    resources = _resources()
    rule = resources["AlertLogRule"]["Properties"]["EventPattern"]
    archive = resources["AlertBusArchive"]["Properties"]["EventPattern"]
    assert archive == rule
