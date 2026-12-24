"""alpha-engine-backstop-telegram-notifier — INDEPENDENT Telegram leg for the
backstop alarm topic (alpha-engine-alarm-backstop).

Subscribes DIRECTLY to the SNS topic (not via EventBridge), forwarding every
CloudWatch alarm message to Telegram via raw urllib — NO nousergon_lib, NO
krepis, NO flow-doctor, NO DynamoDB dedup, NO EventBridge bus involvement.
Shares zero code and zero non-IAM infrastructure with the smart forwarder paths
(sf-telegram-notifier, flow-doctor, etc.).

Designed per alpha-engine-config-I2899 invariant 3: the backstop must never
involve an agent, a queue, or anything that can fail non-obviously. The email
leg (the primary backstop channel) is unaffected — this is an ADDITIONAL
independent channel, and a message it cannot deliver is an error of the function.

Design:
  - urllib only — zero pip dependencies, zero 3rd-party packages
  - Bot token read from SSM at EVERY invoke (no cached credentials)
  - SNS → Lambda direct subscription (no EventBridge, no DLQ)
  - Forwards alarms, and JSON that has a ``message`` text. Any other text is logged
    and skipped: its publisher has its own Telegram leg, so it would arrive twice
  - A failed send raises, so it counts in the function's Errors metric
  - No dedup, no rate-limiting beyond SNS native batching
"""

from __future__ import annotations

import json
import logging
import os
import urllib.error
import urllib.request
from typing import TypedDict, cast

import boto3

logger = logging.getLogger()
logger.setLevel(os.environ.get("LOG_LEVEL", "INFO"))

REGION = os.environ.get("AWS_REGION", "us-east-1")
SSM_BOT_TOKEN_PATH = os.environ.get(
    "SSM_BOT_TOKEN_PATH", "/alpha-engine/TELEGRAM_BOT_TOKEN"
)
SSM_CHAT_ID_PATH = os.environ.get(
    "SSM_CHAT_ID_PATH", "/alpha-engine/TELEGRAM_CHAT_ID"
)
SSM_THREAD_ID_PATH = os.environ.get(
    "SSM_THREAD_ID_PATH",
    "/alpha-engine/FLOW_DOCTOR_TELEGRAM_THREAD_CRITICAL",
)

TELEGRAM_API_BASE = "https://api.telegram.org/bot"


def _ssm_parameter(path: str) -> str:
    """Read a plaintext SSM parameter. Raises on any error (fail-loud: a
    misconfigured SSM path means the forwarder cannot function at all — better
    to surface via CloudWatch logs + the Lambda Errors metric than silently
    drop every alarm)."""
    ssm = boto3.client("ssm", region_name=REGION)
    resp = ssm.get_parameter(Name=path, WithDecryption=True)
    return resp["Parameter"]["Value"]


def _send_telegram(
    bot_token: str,
    chat_id: str,
    text: str,
    thread_id: str | None = None,
) -> dict | None:
    """Send ``text`` to the given Telegram chat/thread via the Bot API.

    Returns the JSON response on success, or None on any non-fatal error (the
    email leg remains the canonical backstop; Telegram delivery failures are
    logged but never raised).

    Uses raw urllib — zero pip dependencies, mirrors the issue's requirement
    that the backstop shares zero code with the smart path.
    """
    payload: dict[str, object] = {
        "chat_id": chat_id,
        "text": text,
        "disable_web_page_preview": True,
    }
    if thread_id:
        payload["message_thread_id"] = int(thread_id)

    data = json.dumps(payload).encode("utf-8")
    url = f"{TELEGRAM_API_BASE}{bot_token}/sendMessage"
    req = urllib.request.Request(url, data=data, method="POST")
    req.add_header("Content-Type", "application/json")

    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            body = resp.read()
            if isinstance(body, bytes):
                body = body.decode("utf-8")
            return json.loads(body)
    except urllib.error.HTTPError as exc:
        body = ""
        try:
            body = exc.read()
            if isinstance(body, bytes):
                body = body.decode("utf-8", errors="replace")
        except Exception:  # noqa: BLE001
            body = str(exc)
        logger.warning("Telegram API HTTP %s: %s", exc.code, body)
        return None
    except urllib.error.URLError as exc:
        logger.warning("Telegram API connection failed: %s", exc.reason)
        return None
    except (OSError, ValueError, json.JSONDecodeError) as exc:
        logger.warning("Telegram send unexpected error: %s", exc)
        return None


class _Trigger(TypedDict, total=False):
    MetricName: str
    Namespace: str
    Dimensions: list[dict[str, str]]


class _Message(TypedDict, total=False):
    """The fields this function reads: CloudWatch's alarm notification, or ``message``."""

    AlarmName: str
    OldStateValue: str
    NewStateValue: str
    NewStateReason: str
    Region: str
    Trigger: _Trigger
    message: str


class _Event(TypedDict, total=False):
    Records: list[dict[str, dict[str, str]]]


def _format_alarm_message(sns_message: _Message) -> str:
    """Build a compact Telegram message from a CloudWatch alarm SNS payload.

    Extracts the key fields (alarm name, state, reason, metric, dimensions,
    link) and formats them for mobile-readable Telegram display.
    """
    alarm_name = sns_message.get("AlarmName", "unknown")
    old_state = sns_message.get("OldStateValue", "?")
    new_state = sns_message.get("NewStateValue", "?")
    reason = sns_message.get("NewStateReason", "")
    region = sns_message.get("Region", REGION)

    # Emoji based on severity
    state_emoji = {
        "ALARM": "🔴",
        "OK": "🟢",
        "INSUFFICIENT_DATA": "⚪",
    }
    emoji = state_emoji.get(new_state, "🔔")

    lines = [
        f"{emoji} BACKSTOP: {alarm_name}"
        if new_state == "ALARM"
        else f"{emoji} BACKSTOP RESOLVED: {alarm_name}",
        f"State: {old_state} → {new_state}",
    ]

    if reason:
        # Reasons can be very long
        if len(reason) > 600:
            reason = reason[:597] + "..."
        lines.append(f"Reason: {reason}")

    # Extract metric info from trigger
    trigger = sns_message.get("Trigger", {})
    metric = trigger.get("MetricName", "")
    namespace = trigger.get("Namespace", "")
    if metric:
        dims = trigger.get("Dimensions", [])
        dim_str = " ".join(
            d["value"] for d in dims if d.get("value")
        )
        lines.append(f"Metric: {namespace} / {metric} {dim_str}")

    # Console link
    encoded_name = alarm_name.replace(" ", "+")
    console_url = (
        f"https://{region}.console.aws.amazon.com/cloudwatch/home"
        f"?region={region}#alarmsV2:alarm/{encoded_name}"
    )
    lines.append(f"AWS Console: {console_url}")

    # Every Telegram message says what is being fixed automatically
    # (nous-ergon-ops observability-policy § Notification — auto-fix line).
    if new_state == "ALARM":
        lines.append(
            "Auto-fix: alpha-engine-overseer-backstop-responder makes one "
            "bounded recovery attempt for this alarm and reports it in its own "
            "message; tonight's nightly sweep (7pm PT) picks up what is left."
        )
    else:
        lines.append("Auto-fix: none needed (resolved).")

    # The resolution half (observability-policy §7.4b; Brian, 2026-10-24): what
    # will END the problem. This Lambda posts to the Bot API directly, so it
    # writes the line itself, in krepis.telegram.DEFAULT_RESOLUTION's wording.
    if new_state == "ALARM":
        lines.append(
            "Resolution: the responder's own message says whether its recovery "
            "ended it. If not, none is tracked yet: tonight's nightly sweep (7pm PT) "
            "files an issue that lists the options and a recommended fix, and later "
            "alerts name it."
        )
    else:
        lines.append("Resolution: none needed (resolved).")

    return "\n".join(lines)


def _text(message: str) -> str | None:
    """The text to send, or ``None`` for a message that is not for this channel."""
    try:
        body = json.loads(message)
    except ValueError:
        return None
    if not isinstance(body, dict):
        return None
    body = cast(_Message, body)
    if "AlarmName" in body:
        return _format_alarm_message(body)
    text = body.get("message")
    return str(text)[:4000] if text else None


def handler(event: _Event, context: object) -> dict[str, object]:  # noqa: ARG001
    """SNS-triggered handler: forward alarms to Telegram.

    Accepts the SNS event shape (``Records[].Sns``) and forwards each alarm to
    the configured Telegram chat, as plain text.

    Returns a summary dict with per-record outcomes. A message that did not
    arrive is an error of the function: Lambda tries twice more, and the
    Errors metric counts it (the email leg is independent).
    """
    records = event.get("Records")
    if records is None:
        # Direct invoke or test payload without Records array — try as a
        # single SNS message body or bare alarm payload.
        records = [{"Sns": {"Message": json.dumps(event)}}]

    # Read secrets at invoke time (no cached credentials).
    bot_token = _ssm_parameter(SSM_BOT_TOKEN_PATH)
    chat_id = _ssm_parameter(SSM_CHAT_ID_PATH)

    # Thread ID is optional — read it best-effort
    thread_id: str | None = None
    try:
        thread_id = _ssm_parameter(SSM_THREAD_ID_PATH)
    except Exception:  # noqa: S110, BLE001
        pass  # no thread — send to the chat's general topic

    results: list[dict[str, object]] = []
    sent_count = failed = 0

    for record in records:
        sns_info = record.get("Sns", {})
        message_str = str(sns_info.get("Message", "{}"))
        message_id = str(sns_info.get("MessageId", "?"))

        text = _text(message_str)
        if text is None:
            logger.info("SNS message %s is not for this channel — skipping", message_id)
            results.append({"message_id": message_id, "status": "skipped"})
            continue
        resp = _send_telegram(bot_token, chat_id, text, thread_id)
        if resp and resp.get("ok"):
            sent_count += 1
            results.append({"message_id": message_id, "status": "sent", "ok": True})
        else:
            err_desc = (resp or {}).get("description", "send failed")
            failed += 1
            logger.warning("Telegram send failed for %s: %s", message_id, err_desc)
            results.append({"message_id": message_id, "status": "failed", "error": err_desc})

    logger.info("backstop-telegram: %d/%d sent", sent_count, len(results))
    if failed:
        raise RuntimeError(f"Telegram refused {failed} of {len(results)} messages")
    return {"status": "ok", "sent": sent_count, "total": len(results), "results": results}
