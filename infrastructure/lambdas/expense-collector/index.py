"""alpha-engine-expense-collector — one normalized monthly spend/quota rollup
for EVERY external service Nous Ergon pays for (or draws quota from), consumed
by the console's Expenses page (alpha-engine-dashboard ``views/50_Expenses.py``).

Providers collected per run (adapter registry, one row each):

  - **aws**            the CUR 2.0 billing export's parquet files
                       (``s3://nous-ergon-fleet-cur-exports``): month-to-date
                       unblended cost per service, a run-rate projection, and
                       the per-``system``-tag daily series. ZERO Cost Explorer
                       calls (alpha-engine-config-I12168).
  - **anthropic_api**  Admin API ``/v1/organizations/cost_report`` when
                       ``/alpha-engine/expenses/ANTHROPIC_ADMIN_KEY`` exists;
                       until then falls back to summing the research fleet's
                       client-side per-call telemetry
                       (``decision_artifacts/_cost_raw/{date}/**.jsonl``,
                       producer: crucible-research ``graph/llm_cost_tracker.py``)
                       — fleet-only, excludes morning-signal et al (noted on the
                       row).
  - **openrouter**     ``/api/v1/credits`` lifetime-usage counter, diffed
                       against a first-run-of-month baseline
                       (``expenses/baselines/{YYYY-MM}.json``).
  - **deepseek**       ``/user/balance`` prepaid balance, diffed the same way
                       (top-ups make the diff conservative; noted on the row).
  - **neon**           ``/api/v2/consumption_history/v2/projects`` — the
                       invoice-aligned metrics Neon bills from
                       (``compute_unit_seconds``, the four ``*_bytes_month``
                       storage metrics, ``public_network_transfer_bytes``,
                       ``extra_branches_month``), priced per project and
                       summed: a real bill, not an estimate. Falls back to the
                       per-project detail counters on plans where the v2
                       endpoint is unreachable (Free), where the bill is $0 and
                       the transfer quota is the binding constraint.
  - **github (org+user)** enhanced billing usage endpoint per account
                       (nousergon org + cipher813 user): billed $ across all
                       products + Actions minutes vs included quota (legacy
                       ``settings/billing/actions`` probed for the included-
                       minutes figure where still served).
  - **fixed rows**     any provider in the budgets SSoT with
                       ``fixed_monthly_usd`` and no live adapter (Claude Max
                       subscription today; future flat subscriptions are
                       config-only additions).

Budgets/quotas SSoT: ``s3://alpha-engine-research/config/expense_budgets.json``
(operator-edited; seeded from ``expense_budgets.seed.json`` next to this file).

Outputs (bucket ``alpha-engine-research``):
  - ``expenses/monthly/{YYYY-MM}.json``  — the period rollup (overwritten,
    latest ``as_of`` wins; prior months accumulate for history)
  - ``expenses/latest.json``             — same doc, stable key for the console
  - ``expenses/baselines/{YYYY-MM}.json``— month-start counter baseline
    (first-writer-wins, backfilled per-counter as new providers appear)
  - ``expenses/snapshots/{date}.json``   — first reading of each day's raw
    counters (future trend charts; conditional PUT, first-writer-wins)
  - ``expenses/reconciliation/{YYYY-MM}.json`` — month-close true-up
    (alpha-engine-config#2849): once the just-closed month's providers have
    finalized, each provider's FINAL actual is re-queried and compared to what
    was last projected/accrued for that month. Producer: this Lambda's
    ``reconcile`` mode (see below). Consumer: crucible-dashboard's Expenses
    page "Reconciliation (prior months)" section.

Two invocation modes, dispatched off ``event["mode"]`` (default
``"collect"``) — the established pattern for this Lambda's own scheduling
(one function, two EventBridge Scheduler rules with different ``Input``; see
``deploy.sh``'s ``SCHED_NAMES``/``SCHED_CRONS``/``SCHED_INPUTS``):
  - ``"collect"`` (default) — the twice-daily live MTD rollup described above.
  - ``"reconcile"`` — month-close true-up, scheduled ~03:00 UTC on the 2nd of
    each month (after providers finalize the prior month). Re-queries each
    provider's adapter with a CLOSED prior-month window (never re-derives a
    provider's own arithmetic — same principle as the AWS forecast fix:
    anchor to what the provider reports) and diffs against the prior month's
    already-recorded ``expenses/monthly/{YYYY-MM}.json`` rollup.

Failure posture (CLAUDE.md no-silent-fails): each provider adapter is
independently fenced — a single provider API outage must not blank the other
rows, so an adapter exception is RECORDED on that row (``status="error"`` +
message, rendered red by the console page and logged with traceback here)
rather than propagated. The handler still RAISES if the budgets SSoT and every
adapter fail together, or if the artifact write fails — a rollup that can't
record anything is a dead check and must trip the Lambda error metric.

Over-budget Telegram alert (alpha-engine-config#2843): after the rollup write,
any provider row whose ``pace`` flips to ``"over"`` gets a RISING-EDGE Telegram
ping via flow-doctor's OPS_HEALTH topic — once per provider per calendar
month, re-arming if the row drops back under budget/quota and later re-crosses.
State lives at ``expenses/alert_state/{YYYY-MM}.json`` (provider key → last-
observed breached flag), mirroring the (now-retired) usage-pace-alert Lambda's
rising-edge mechanism (git history @ nousergon-data#831~1:
infrastructure/lambdas/usage-pace-alert/index.py). This is a NOTIFICATION
ONLY — usage-pacing ENFORCEMENT (predictive gates) was dismantled fleet-wide
2026-07-14 (Brian ruling) and must never be re-added here. It is also fully
distinct from the separate Claude-Max WET pace alert that Lambda used to send
(different Lambda, different data source) — no duplication.
"""

from __future__ import annotations

import calendar
import copy
import hashlib
import json
import logging
import os
import re
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime, timedelta, timezone
from typing import Any, cast

import boto3

import cur_parquet

from flow_doctor_telegram import notify_via_flow_doctor
from nousergon_lib.flow_doctor_fleet import FleetTelegramTopic

logger = logging.getLogger()
logger.setLevel(os.environ.get("LOG_LEVEL", "INFO"))

REGION = os.environ.get("AWS_REGION", "us-east-1")

# --------------------------------------------------------------------------
# SPEND-MONITOR repository_dispatch (alpha-engine-config-I11374)
# --------------------------------------------------------------------------
# GitHub DROPS `schedule:` events under load. Measured 2026-09-22:
# `alpha-engine-config/.github/workflows/aws-spend-monitor.yml` declares
# cron("10 14 * * *") and its 14:10Z fire had still not arrived at 15:17Z;
# the previous day's landed at 19:17Z, 5h07m late; `scheduled_workflow_health`
# reports ~16 fleet workflows delivering 0 of 1 declared daily fires.
#
# That is not cosmetic. FIVE rows in alpha-engine-config's
# COST_CONTROL_REGISTRY.yaml take their evidence from that workflow's latest
# SCHEDULE-triggered run, and check_cost_control_health.py's
# EXCLUDED_EVIDENCE_EVENTS = {"workflow_dispatch"} deliberately refuses a
# hand-dispatched run as cadence evidence — so a dropped cron leaves five cost
# controls reading `failing` with nothing anyone can do about it by hand.
#
# WHY THIS LAMBDA AND NOT A NEW SCHEDULE. Brian's 2026-08-07 automation pause
# (alpha-engine-config-I6617) removes the schedule from every automatic AWS
# process bar a named few, and its scope is exactly "EventBridge rules or
# Scheduler schedules". A NEW schedule would need a new, individually-ruled
# pause exception. This Lambda's twice-daily schedule is ALREADY un-paused by
# Brian's 2026-08-11 ruling (config#6613), is in the same cost domain, and
# fires TWICE a day rather than once. The manifest states this precedent for
# the weekly-SF silence dead-man: "that check was given THIS trigger rather
# than a new one of its own, so it needed no `pending` entry".
#
# The GHA cron is deliberately LEFT IN PLACE for now. This path is unproven,
# and `aws-spend-monitor.yml` is the only automatic route from a cost breach
# to Brian (alpha-engine-config-I11223) — replacing an unreliable trigger with
# an unproven one, in one step, is how that route goes dark. Removing the cron
# is a follow-up gated on this dispatch being observed to work.
SPEND_MONITOR_DISPATCH_ENABLED = (
    os.environ.get("SPEND_MONITOR_DISPATCH_ENABLED", "true").lower() == "true"
)
SPEND_MONITOR_DISPATCH_REPO = os.environ.get(
    "SPEND_MONITOR_DISPATCH_REPO", "nousergon/alpha-engine-config")
SPEND_MONITOR_DISPATCH_EVENT_TYPE = os.environ.get(
    "SPEND_MONITOR_DISPATCH_EVENT_TYPE", "aws-spend-monitor")
# Reuses the sf-watch dispatcher's fine-grained PAT rather than minting a
# second secret: that PAT already dispatches to this exact repo
# (saturday-sf-watch-dispatcher's DISPATCH_REPO defaults to
# nousergon/alpha-engine-config), so the capability is identical and no new
# secret has to be created by hand. The parameter NAME is dispatcher-specific
# and that is a wart — a dedicated `/alpha-engine/expense_collector/github_pat`
# is tracked as a follow-up on alpha-engine-config-I11374.
GITHUB_PAT_SSM_PARAM = os.environ.get(
    "GITHUB_PAT_SSM_PARAM", "/alpha-engine/saturday_sf_watch/github_pat")
_DISPATCH_TIMEOUT_SEC = 10
BUCKET = os.environ.get("EXPENSE_BUCKET", "alpha-engine-research")

BUDGETS_KEY = os.environ.get("EXPENSE_BUDGETS_KEY", "config/expense_budgets.json")
MONTHLY_PREFIX = "expenses/monthly/"
LATEST_KEY = "expenses/latest.json"
BASELINE_PREFIX = "expenses/baselines/"
SNAPSHOT_PREFIX = "expenses/snapshots/"
COST_RAW_PREFIX = "decision_artifacts/_cost_raw/"
DEGRADED_COST_SOURCES = frozenset({"unpriced", "usage_unreported"})
ALERT_STATE_PREFIX = "expenses/alert_state/"
RECONCILIATION_PREFIX = "expenses/reconciliation/"

# AWS spend source: the CUR 2.0 billing export, NEVER Cost Explorer
# (alpha-engine-config-I12168, Brian 2026-10-08: "shut Cost Explorer down
# completely and bypass it"). Every Cost Explorer request bills $0.01, an
# unbounded caller burned $441.67 in four days (I10389), and AWS Support
# processes that credit only once the account makes no Cost Explorer calls at
# all. This Lambda was the last machine caller; it now reads the export the
# console's v2 cost pane already reads. `test_handler.py::TestNoCostExplorer`
# fails on any `ce` client, and the role's iam-policy.json grants no `ce:`.
#
# The export is codified in nous-ergon-ops `infrastructure/billing/cur-export/`.
# Its name and S3 prefix are both `nous-ergon-fleet-cur`, so data lands one
# level deeper than either alone suggests (measured 2026-10-02).
CUR_BUCKET = os.environ.get("EXPENSE_CUR_BUCKET", "nous-ergon-fleet-cur-exports")
CUR_DATA_PREFIX = "nous-ergon-fleet-cur/nous-ergon-fleet-cur/data"
CUR_COST = "line_item_unblended_cost"
CUR_USAGE_START = "line_item_usage_start_date"
CUR_PRODUCT = "line_item_product_code"
CUR_USAGE_TYPE = "line_item_usage_type"
CUR_LINE_TYPE = "line_item_line_item_type"
CUR_SYSTEM_TAG = "resource_tags_user_system"
CUR_SERVICE_COLUMNS = (CUR_COST, CUR_USAGE_START, CUR_PRODUCT, CUR_USAGE_TYPE, CUR_LINE_TYPE)
# The export refreshes up to three times a day. A period file older than this
# means the export itself has stopped; republishing it under a fresh `as_of`
# would hide that from every consumer, which grade freshness on `as_of`.
CUR_MAX_AGE_HOURS = float(os.environ.get("EXPENSE_CUR_MAX_AGE_HOURS", "36"))
# Through this day of the month the PRIOR period's days are still flagged
# `estimated` (AWS finalises the bill in the first days of the month).
CUR_FINALISED_BY_DAY = 5
# Covered usage and its negation cancel; the recurring fee is the commitment.
_CUR_NETTING_LINE_TYPES = {"SavingsPlanCoveredUsage", "SavingsPlanNegation"}

# Export product code -> the SERVICE name Cost Explorer emitted, which
# EXPENSE_BUDGETS.yaml keys every AWS line on. Kept in step with
# alpha-engine-config `scripts/aws_spend_cur.py::PRODUCT_TO_SERVICE`. Every
# code the account billed under in 2026-09/10 is here; a new one publishes
# under its raw code and is graded `unbudgeted` by the monitor (loud).
PRODUCT_TO_SERVICE = {
    "AmazonS3": "Amazon Simple Storage Service",
    "AmazonStates": "AWS Step Functions",
    "AWSStepFunctions": "AWS Step Functions",
    "AmazonCloudWatch": "AmazonCloudWatch",
    "AWSCostExplorer": "AWS Cost Explorer",
    "AmazonVPC": "Amazon Virtual Private Cloud",
    "AmazonECR": "Amazon EC2 Container Registry (ECR)",
    "AWSSystemsManager": "AWS Systems Manager",
    "AmazonDynamoDB": "Amazon DynamoDB",
    "AWSLambda": "AWS Lambda",
    "AmazonSNS": "Amazon Simple Notification Service",
    "AWSQueueService": "Amazon Simple Queue Service",
    "AWSEvents": "CloudWatch Events",
    "awskms": "AWS Key Management Service",
    "AWSCloudTrail": "AWS CloudTrail",
    "AWSBudgets": "AWS Budgets",
    "AmazonCloudFront": "Amazon CloudFront",
    "AmazonEFS": "Amazon Elastic File System",
    "AWSCloudFormation": "AWS CloudFormation",
    "AWSGlue": "AWS Glue",
    "AWSResourceGroupsTaggingAPI": "AWS Resource Groups Tagging API",
    "AmazonEventBridgeScheduler": "Amazon EventBridge Scheduler",
    "CodeBuild": "CodeBuild",
    "AWSCodeBuild": "CodeBuild",
    "AmazonSES": "Amazon Simple Email Service",
    "AmazonPolly": "Amazon Polly",
    "AWSFIS": "AWS Fault Injection Simulator",
    "ComputeSavingsPlans": "Savings Plans for AWS Compute usage",
}
EC2_COMPUTE = "Amazon Elastic Compute Cloud - Compute"
# Cost Explorer's "EC2 - Compute" is instance hours; everything else EC2 bills
# (EBS, snapshots, CPU credits, ...) is "EC2 - Other".
_EC2_COMPUTE_MARKERS = ("BoxUsage", "SpotUsage", "DedicatedUsage", "HostUsage",
                        "ReservedHostUsage", "UnusedBox")

# The cost-allocation tag key every system's resources carry
# (`system=crucible-v2`, ...). Grouping by it splits each day's account total
# into one line per system; the untagged remainder is published under
# UNTAGGED_SYSTEM so the groups still sum to the account total.
SPEND_TAG_KEY = "system"
UNTAGGED_SYSTEM = "(untagged)"
# Crucible's cost clause grades the trailing 30 COMPLETE days and, on the 1st
# through the 3rd, the whole prior calendar month. The series therefore starts
# at the earlier of the prior month's 1st and 31 days ago -- at most ~62 daily
# days, at most three billing periods.
DAILY_BY_SYSTEM_MIN_DAYS = 31

# Month-close reconciliation (alpha-engine-config#2849) — |delta_pct| beyond
# this is "visible drift", not rounding/timing noise. Matches the console's
# highlight threshold in shared/expense_view.py (kept in lockstep — a
# reconciliation row this Lambda flags but the console renders unhighlighted,
# or vice versa, would be worse than either being wrong alone).
RECONCILIATION_DELTA_PCT_THRESHOLD = 0.08

# Over-budget Telegram alert (config#2843) — notification only, OPS_HEALTH
# topic (this is an advisory pace signal, not a critical incident; unlike the
# retired usage-pace-alert's OVER tier it does not also fan out to CRITICAL).
_FLOW_NAME = "expense-collector"
_DB_BASENAME = "flow_doctor_expense_collector"
_ALERT_TOPICS = (FleetTelegramTopic.OPS_HEALTH,)

# SSM parameter names (batch-read; absent ones degrade that row to
# status="not_configured", never the whole run).
SSM_OPENROUTER = "/alpha-engine/OPENROUTER_API_KEY"
SSM_DEEPSEEK = "/symposion/DEEPSEEK_API_KEY"
SSM_NEON = "/alpha-engine/NEON_API_KEY"
SSM_NEON_QUOTA_GB = "/alpha-engine/NEON_DATA_TRANSFER_QUOTA_GB"
# Verified 2026-07-17: of the fleet's six GitHub tokens, ONLY this one can read
# the enhanced org billing-usage endpoint (the groom/config-runner/etc PATs all
# 403). No existing token can see the cipher813 PERSONAL account's billing —
# that needs a user-scoped fine-grained PAT with "Plan: read", wired below.
SSM_GITHUB_TOKEN = "/alpha-engine/GITHUB_TOKEN"
SSM_GITHUB_USER_PAT = "/alpha-engine/expenses/GITHUB_USER_BILLING_PAT"
SSM_ANTHROPIC_ADMIN = "/alpha-engine/expenses/ANTHROPIC_ADMIN_KEY"
SSM_PARAMS = [SSM_OPENROUTER, SSM_DEEPSEEK, SSM_NEON, SSM_NEON_QUOTA_GB,
              SSM_GITHUB_TOKEN, SSM_GITHUB_USER_PAT, SSM_ANTHROPIC_ADMIN]

GITHUB_ORG = "nousergon"
GITHUB_USER = "cipher813"

HTTP_TIMEOUT = 25
# Don't call a projection before ~1 day of month has elapsed — a 2h-old month
# extrapolates garbage.
MIN_PROJECTION_FRAC = 0.03


# ---------------------------------------------------------------------------
# Small primitives
# ---------------------------------------------------------------------------

def _now_utc() -> datetime:
    return datetime.now(timezone.utc)


def _http_json(url: str, headers: dict | None = None) -> dict:
    """GET ``url`` and parse JSON. Raises RuntimeError with a body snippet on
    any non-2xx / parse failure — adapter fences turn that into a row error."""
    req = urllib.request.Request(url, headers={"User-Agent": "alpha-engine-expense-collector",
                                               **(headers or {})})
    try:
        with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT) as resp:
            return json.loads(resp.read())
    except urllib.error.HTTPError as exc:
        snippet = exc.read()[:300].decode("utf-8", "replace")
        raise RuntimeError(f"HTTP {exc.code} from {url}: {snippet}") from exc


_HTTP_STATUS_RE = re.compile(r"^HTTP (\d+)\b")


def _log_provider_failed(key: str, exc: Exception) -> None:
    """One stable, greppable ERROR line per provider adapter failure —
    ``alpha-engine-config-I10013`` deliverable 1's CloudWatch metric filter
    matches this exact literal prefix (``infrastructure/cloudwatch/
    metric_filters/alpha-engine-expense-collector-provider-failed.json`` in
    ``nous-ergon-ops``). Logged IN ADDITION to the caller's own
    ``logger.exception`` traceback, never in place of it: a metric filter
    needs a substring that never varies in shape, and a traceback's first
    line already varies per exception type (S3 error, JSON decode error, a
    bug) where ``_http_json``'s ``"HTTP <code> from ..."`` shape does not
    apply. ``status`` is that HTTP code when the failure came through
    ``_http_json``, else ``"n/a"`` for a non-HTTP failure.
    """
    match = _HTTP_STATUS_RE.match(str(exc))
    status = match.group(1) if match else "n/a"
    logger.error("provider_failed provider=%s status=%s", key, status)


def _month_window(now: datetime) -> dict:
    """Calendar-month (UTC) window: period id, start, length, elapsed fraction.
    All the providers here bill on calendar months (UTC or close enough that a
    sub-day skew doesn't move an over/under-pace call)."""
    start = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    days = calendar.monthrange(now.year, now.month)[1]
    total_s = days * 86400.0
    return {
        "period": now.strftime("%Y-%m"),
        "start": start,
        "total_seconds": total_s,
        "elapsed_frac": min(max((now - start).total_seconds() / total_s, 0.0), 1.0),
        "now": now,
    }


def _month_elapsed_days(mw: dict[str, float]) -> float:
    """Days of the calendar month elapsed, from the window ``_month_window`` built."""
    return mw["elapsed_frac"] * mw["total_seconds"] / 86400.0


def _project(mtd: float, elapsed_frac: float, observed_frac: float | None = None) -> float | None:
    """Straight-line month-end projection. ``observed_frac`` is the fraction of
    the month the measurement actually covers (< elapsed_frac when a baseline
    was established mid-month) — extrapolation runs FORWARD only, so a partial
    baseline never fabricates early-month spend."""
    obs = elapsed_frac if observed_frac is None else observed_frac
    if obs < MIN_PROJECTION_FRAC:
        return None
    return mtd + (mtd / obs) * (1.0 - elapsed_frac)


def _pace(projected: float | None, limit: float | None) -> str | None:
    if projected is None or limit is None:
        return None
    return "over" if projected > limit else "under"


# config-I6613 — days of runway remaining before a PREPAID account hits zero.
#
# Root incident: on 2026-08-05..08 the DeepSeek account ran out and every
# autonomous lane in the fleet returned `402 Insufficient Balance` for three
# days, through a live three-day trading outage, while sf-watch dutifully
# dispatched a diagnose agent each morning that died on the same 402 within 90
# seconds. The balance was ALREADY BEING COLLECTED here — `credits_remaining`
# for OpenRouter, `total_balance` for DeepSeek — and buried in a `detail` blob
# nothing reads. Collected is not observed.
#
# Threshold is in DAYS, not dollars, because the useful question is "how long
# have I got", and a dollar floor means something different at $0.30/month and
# at $30/month. A 402 is the event where days_to_zero already reached 0, so
# this has to fire strictly before that.
BALANCE_ALERT_DAYS = float(os.environ.get("BALANCE_ALERT_DAYS", "7"))
#: Below this the burn estimate is noise and days_to_zero is not computed —
#: same reasoning as MIN_PROJECTION_FRAC, applied to the same measurement.
MIN_BURN_USD_PER_DAY = 1e-6


def _days_to_zero(balance_usd: float | None, mtd_cost_usd: float | None,
                  mw: dict, observed_frac: float | None = None) -> float | None:
    """Runway in days at the burn actually observed this month, or None.

    None where it cannot be honestly computed — no balance, no spend measured,
    a burn indistinguishable from zero, or an observation window too short to
    extrapolate from. None is UNKNOWN; the caller must not read it as safe.
    """
    if balance_usd is None or mtd_cost_usd is None:
        return None
    obs = mw["elapsed_frac"] if observed_frac is None else observed_frac
    if obs < MIN_PROJECTION_FRAC:
        return None
    observed_days = (mw["total_seconds"] / 86400.0) * obs
    if observed_days <= 0:
        return None
    burn_per_day = mtd_cost_usd / observed_days
    if burn_per_day < MIN_BURN_USD_PER_DAY:
        return None
    # A balance already at or below zero is not "0.0 days of runway left" in a
    # projection sense — it is an outage in progress. Clamp at 0 so the caller
    # alerts rather than emitting a negative.
    return round(max(balance_usd, 0.0) / burn_per_day, 2)


def _stamp_funded_balance(row: dict, mw: dict, balance_usd: float | None,
                          observed_frac: float | None = None) -> dict:
    """Promote a prepaid balance to a first-class row field and derive its
    runway. Call AFTER the row's ``mtd_cost_usd`` is final (in place)."""
    row["funded_balance_usd"] = (
        None if balance_usd is None else round(balance_usd, 4))
    row["days_to_zero"] = _days_to_zero(
        balance_usd, row.get("mtd_cost_usd"), mw, observed_frac)
    return row


def _row(key: str, label: str, **kw: Any) -> dict:  # pyright: ignore[reportExplicitAny, reportMissingTypeArgument, reportUnknownParameterType]  # free-form row fields
    base = {
        "key": key, "label": label, "status": "ok",
        "mtd_cost_usd": None, "projected_month_end_usd": None,
        "budget_usd": None, "pace": None, "quota": None,
        # config-I6613 — prepaid depletion. `funded_balance_usd` is what is
        # LEFT, not what has been spent; `days_to_zero` is when the lights go
        # out at the observed burn. Both are None for a provider that bills in
        # arrears (Anthropic, AWS, Neon) and for one whose balance could not
        # be read — None means UNKNOWN and must never render as healthy.
        "funded_balance_usd": None, "days_to_zero": None,
        "source": None, "detail": {}, "note": None, "error": None,
    }
    base.update(kw)
    return base


def _finish_usd_row(row: dict, mw: dict, budget_usd: float | None,
                    observed_frac: float | None = None) -> dict:
    """Stamp projection + pace onto a $-denominated row (in place)."""
    row["budget_usd"] = budget_usd
    if row["mtd_cost_usd"] is not None and row["projected_month_end_usd"] is None:
        row["projected_month_end_usd"] = _project(row["mtd_cost_usd"], mw["elapsed_frac"],
                                                  observed_frac)
    row["pace"] = _pace(row["projected_month_end_usd"], budget_usd)
    return row


# ---------------------------------------------------------------------------
# S3 helpers
# ---------------------------------------------------------------------------

def _s3_json(s3: Any, key: str) -> dict | None:  # pyright: ignore[reportExplicitAny, reportMissingTypeArgument, reportUnknownParameterType]  # untyped SDK object; bare dicts pre-date the strict gate
    try:
        return json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
    except Exception as exc:  # noqa: BLE001 — absence is an expected state here;
        # callers decide whether a missing doc is fatal (budgets → warning list).
        code = str(getattr(exc, "response", {}).get("Error", {}).get("Code", ""))
        if code not in {"NoSuchKey", "404"}:
            logger.warning("S3 read %s failed: %s", key, exc)
        return None


def _put_json(s3: Any, key: str, doc: dict, if_none_match: bool = False) -> bool:  # pyright: ignore[reportExplicitAny, reportMissingTypeArgument, reportUnknownParameterType]  # untyped SDK object; bare dicts pre-date the strict gate
    kwargs = {"Bucket": BUCKET, "Key": key, "ContentType": "application/json",
              "Body": json.dumps(doc, indent=2, default=str).encode()}
    if if_none_match:
        kwargs["IfNoneMatch"] = "*"
    try:
        s3.put_object(**kwargs)
        return True
    except Exception as exc:  # noqa: BLE001 — 412 = another writer won the
        # first-writer-wins race for a baseline/snapshot; that is the designed
        # outcome, not a failure. Anything else re-raises.
        code = str(getattr(exc, "response", {}).get("Error", {}).get("Code", ""))
        if if_none_match and code in {"PreconditionFailed", "412"}:
            return False
        raise


def scan_cost_source_degradations(
    s3: Any, now: datetime,  # pyright: ignore[reportExplicitAny]  # untyped SDK object
) -> dict[tuple[str, str, str], int]:
    """Count soft cost-record degradations in the latest seven UTC partitions.

    Malformed JSONL is a scan failure rather than evidence of zero degraded
    rows; callers surface it as a warning and keep the rollup alive.
    """
    counts: dict[tuple[str, str, str], int] = {}
    for days_ago in range(7):
        partition = (now.date() - timedelta(days=days_ago)).isoformat()
        prefix = f"{COST_RAW_PREFIX}{partition}/"
        paginator = s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                if not key.endswith(".jsonl"):
                    continue
                body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
                for line_number, raw_line in enumerate(body.splitlines(), start=1):
                    if not raw_line.strip():
                        continue
                    try:
                        row = json.loads(raw_line)
                    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                        raise ValueError(
                            f"invalid cost JSONL at s3://{BUCKET}/{key}:{line_number}"
                        ) from exc
                    source = row.get("cost_source")
                    if source not in DEGRADED_COST_SOURCES:
                        continue
                    callsite = str(row.get("callsite_id") or "(missing callsite_id)")
                    group = (partition, callsite, source)
                    counts[group] = counts.get(group, 0) + 1
    return counts


def alert_cost_source_degradations(
    counts: dict[tuple[str, str, str], int],
) -> bool:
    """Send one warning digest for degraded cost rows; never fail collection."""
    if not counts:
        return False
    lines = ["⚠️ *Cost records need pricing/usage attention*"]
    lines.extend(
        f"• `{day}` `{callsite}` `{source}`: *{count}*"
        for (day, callsite, source), count in sorted(counts.items())
    )
    identity = json.dumps(sorted(counts.items()), separators=(",", ":"))
    fingerprint = hashlib.sha256(identity.encode()).hexdigest()[:16]
    try:
        return notify_via_flow_doctor(
            "\n".join(lines), silent=False, severity="warning",
            dedup_key=f"{_FLOW_NAME}:cost-source-degradation:{fingerprint}",
            flow_name=_FLOW_NAME, topics=_ALERT_TOPICS,
            db_basename=_DB_BASENAME,
            context={"degraded_cost_rows": sum(counts.values())},
            source="flow-doctor:expense-collector",
        )
    except Exception as exc:  # noqa: BLE001 — notification surface only
        logger.warning("cost-source degradation alert send failed (non-fatal): %s", exc)
        return False


def run_cost_source_degradation_alert(
    s3: Any, now: datetime,  # pyright: ignore[reportExplicitAny]  # untyped SDK object
) -> dict[str, object]:
    """Run the best-effort scan and distinguish scan failure from zero rows."""
    try:
        counts = scan_cost_source_degradations(s3, now)
        return {
            "groups": len(counts),
            "rows": sum(counts.values()),
            "alerted": alert_cost_source_degradations(counts),
        }
    except Exception as exc:  # noqa: BLE001 — soft signal, rollup remains valid
        logger.warning("cost-source degradation scan failed (non-fatal): %s", exc)
        return {"error": str(exc)[:300]}


# ---------------------------------------------------------------------------
# Over-budget Telegram alert (config#2843) — rising-edge state per provider,
# per calendar month. Mirrors the retired usage-pace-alert Lambda's
# _load_state/_save_state/notify_via_flow_doctor mechanism (git history @
# nousergon-data#831~1) rather than reimplementing it.
# ---------------------------------------------------------------------------

#: A provider already paged "over" this month re-arms only when its projection falls
#: below this share of its budget. A projection that wobbles across the budget line
#: (lumpy early-month billing) is one standing condition, not a new breach each time
#: it re-crosses: AWS paged on 12-02 and again on 12-03 for the same 172 budget
#: (alpha-engine-config-I14071). A real recovery (projection well under) still re-arms.
ALERT_REARM_RATIO = 0.9


def _within_rearm_band(row: dict[str, Any]) -> bool:  # pyright: ignore[reportExplicitAny]  # free-form row fields
    """True while a row's projection is still within ``ALERT_REARM_RATIO`` of its budget."""
    projected, budget = row.get("projected_month_end_usd"), row.get("budget_usd")
    if not isinstance(projected, (int, float)) or not isinstance(budget, (int, float)):
        return False
    return budget > 0 and projected >= ALERT_REARM_RATIO * budget


def _alert_state_key(period: str) -> str:
    return f"{ALERT_STATE_PREFIX}{period}.json"


def _load_alert_state(s3: Any, period: str) -> dict:  # pyright: ignore[reportExplicitAny, reportMissingTypeArgument, reportUnknownParameterType]  # untyped SDK object; bare dicts pre-date the strict gate
    """Prior per-provider breached flags for THIS calendar-month period;
    ``{}`` (nothing armed) if absent, unreadable, or malformed — so a fresh
    month naturally starts with every provider re-armed. Best-effort: a read
    failure is treated as "no prior state" (worst case: one duplicate alert),
    never raises (this is dedup bookkeeping, not the primary breach signal —
    the pace itself already comes from the rollup written above)."""
    key = _alert_state_key(period)
    try:
        obj = s3.get_object(Bucket=BUCKET, Key=key)
        data = json.loads(obj["Body"].read())
    except Exception as exc:  # noqa: BLE001 — absence expected; bad blob recoverable
        code = str(getattr(exc, "response", {}).get("Error", {}).get("Code", ""))
        if code not in {"NoSuchKey", "404", "403"}:
            logger.warning("could not read expense alert state %s: %s", key, exc)
        return {}
    if not isinstance(data, dict) or not isinstance(data.get("providers"), dict):
        return {}
    return data


def _save_alert_state(s3: Any, period: str, breached: dict[str, bool]) -> None:  # pyright: ignore[reportExplicitAny]  # untyped SDK object
    """Persist this run's observed per-provider breached flags. Best-effort: a
    write failure only risks a duplicate alert next run (logged), never a
    missed breach (the breach itself already surfaced via Telegram)."""
    key = _alert_state_key(period)
    try:
        s3.put_object(
            Bucket=BUCKET, Key=key, ContentType="application/json",
            Body=json.dumps({"period": period, "providers": breached}, indent=2).encode(),
        )
    except Exception as exc:  # noqa: BLE001 — dedup state; failure only risks a dup ping
        logger.warning("could not persist expense alert state %s: %s", key, exc)


def _over_budget_line(row: dict[str, Any]) -> str:  # pyright: ignore[reportExplicitAny]  # free-form row fields
    return (
        f"*{row['label']}*: MTD ${row['mtd_cost_usd']:,.2f}"
        + (f" → projected ${row['projected_month_end_usd']:,.2f}"
           if row.get("projected_month_end_usd") is not None else "")
        + (f" (budget ${row['budget_usd']:,.2f})" if row.get("budget_usd") is not None else "")
    )


def _alert_over_budget(rows: list[dict[str, Any]], period: str) -> bool:  # pyright: ignore[reportExplicitAny]  # free-form row fields
    """ONE Telegram ping for every provider row that RISING-EDGE flipped to
    ``pace == "over"`` in this run (alpha-engine-config-I14071). Early in a
    month several providers cross at once on a thin extrapolation, and a
    message per provider sent four on 2026-12-02. Every provider still gets its
    own line, so nothing is dropped; only the number of messages changes.
    Delivery-surface failure is logged, never raised — the breach itself is
    already recorded in the rollup artifact."""
    if not rows:
        return False
    text = (
        "\U0001f6a8 *Expense pacing — over budget/quota*\n"
        f"Projected to end {period} over budget/quota:\n"
        + "\n".join(_over_budget_line(r) for r in rows)
        + "\n_See the Expenses page in the console for detail._"
    )
    keys: list[str] = sorted(str(r["key"]) for r in rows)
    # One key per (month, set of providers): the same set re-sent is deduped,
    # a provider joining the set later is a different message.
    dedup_key = f"{_FLOW_NAME}:over-budget:{period}:{','.join(keys)}"
    try:
        return notify_via_flow_doctor(
            text, silent=False, severity="warning", dedup_key=dedup_key,
            flow_name=_FLOW_NAME, topics=_ALERT_TOPICS, db_basename=_DB_BASENAME,
            context={"providers": keys, "period": period, "pace": "over"},
            # Matches playbooks.yaml's registered `expense_collector_telegram`
            # class source exactly (config-I3513).
            source="flow-doctor:expense-collector",
        )
    except Exception as exc:  # noqa: BLE001 — delivery surface only
        logger.warning("over-budget alert Telegram send failed (non-fatal): %s", exc)
        return False


#: Days of the month the run rate must cover before a projection may page
#: (Brian, 2026-12-02, alpha-engine-config-I14071). On day 1 one day of spend is
#: multiplied by the month and every provider with a small line reads "over".
PACING_HOLD_DAYS = 7.0


def run_over_budget_alerts(s3: Any, period: str, rows: list[dict], elapsed_days: float | None = None) -> dict:  # pyright: ignore[reportExplicitAny, reportMissingTypeArgument, reportUnknownParameterType]  # untyped SDK object; bare dicts pre-date the strict gate  # pyright: ignore[reportExplicitAny, reportMissingTypeArgument, reportUnknownParameterType]  # untyped SDK object; bare dicts pre-date the strict gate
    """Rising-edge Telegram alert pass over this run's rows. Fires once per
    provider per calendar month on the FIRST flip to ``pace == "over"`` (all
    providers that flip in one run share ONE message); stays
    quiet on sustained breach; re-arms (allows a new ping) the moment a row
    drops back to any non-"over" pace AND its projection is below
    ``ALERT_REARM_RATIO`` of budget, so a later real re-breach in the same
    month alerts again but a wobble around the budget line does not. Never raises — this is a notification-only enhancement
    layered after the rollup write already succeeded; a bug here must not cost
    the rollup itself (config#2843 scope: notification only, no enforcement).

    ``elapsed_days`` below ``PACING_HOLD_DAYS`` holds the whole pass: nothing is
    sent and the rising-edge state is left as it was, so a provider that is
    still over on day 7 alerts then (None keeps the pre-hold behaviour)."""
    if elapsed_days is not None and elapsed_days < PACING_HOLD_DAYS:
        held: dict[str, object] = {
            "alerted": [], "held": f"{elapsed_days:.1f} of {PACING_HOLD_DAYS:g} days of data"}
        return held
    try:
        state = cast(dict[str, Any], _load_alert_state(s3, period))  # pyright: ignore[reportExplicitAny]
        prev = cast(dict[str, bool], state.get("providers", {}))
        new_state: dict[str, bool] = {}
        fresh: list[dict[str, Any]] = []  # pyright: ignore[reportExplicitAny]
        for row in rows:
            key = cast(str, row["key"])
            breached = row.get("pace") == "over"
            paged = bool(prev.get(key, False))
            # Still inside the band after a page: stay disarmed, no new message.
            new_state[key] = breached or (paged and _within_rearm_band(cast(dict[str, Any], row)))  # pyright: ignore[reportExplicitAny]
            if breached and not paged:
                fresh.append(cast(dict[str, Any], row))  # pyright: ignore[reportExplicitAny]
        sent = _alert_over_budget(fresh, period)
        alerted: list[str] = [str(r["key"]) for r in fresh] if sent else []
        _save_alert_state(s3, period, new_state)
        return {"alerted": alerted}
    except Exception as exc:  # noqa: BLE001 — notification-only; never masks the rollup
        logger.warning("over-budget alert pass failed (non-fatal, rollup unaffected): %s", exc)
        return {"alerted": [], "error": str(exc)[:300]}


def _alert_balance_depletion(row: dict, period: str) -> bool:
    """Telegram ping for a prepaid account about to run dry. Delivery-surface
    failure is logged, never raised — the runway itself is already on the
    rollup artifact."""
    bal = row.get("funded_balance_usd")
    dtz = row.get("days_to_zero")
    if bal is not None and bal <= 0:
        headline = (f"*{row['label']}* is at ${bal:,.2f} — **already unfunded**. "
                    "Every call routed to it is failing with 402.")
    else:
        headline = (f"*{row['label']}* has ${bal:,.2f} left, "
                    f"about **{dtz:.1f} days** at the current burn.")
    text = (
        "\U0001f4b3 *Provider balance — running out*\n"
        + headline
        + (f"\nMTD spend ${row['mtd_cost_usd']:,.2f} ({period})."
           if row.get("mtd_cost_usd") is not None else "")
        + "\n_Top up before it reaches zero — a 402 takes every lane routed "
          "through this account down at once, and the lanes cannot report it._"
    )
    dedup_key = f"{_FLOW_NAME}:balance:{row['key']}:{period}"
    try:
        return notify_via_flow_doctor(
            text, silent=False, severity="critical", dedup_key=dedup_key,
            flow_name=_FLOW_NAME, topics=_ALERT_TOPICS, db_basename=_DB_BASENAME,
            context={"provider": row["key"], "period": period,
                     "funded_balance_usd": bal, "days_to_zero": dtz},
            source="flow-doctor:expense-collector",
        )
    except Exception as exc:  # noqa: BLE001 — delivery surface only
        logger.warning("balance-depletion alert Telegram send failed (non-fatal): %s", exc)
        return False


def _is_depleting(row: dict) -> bool:
    """True when a prepaid account is at or below zero, or within
    ``BALANCE_ALERT_DAYS`` of it at the observed burn.

    A row with no balance (arrears billing) or an unmeasurable burn returns
    False — this predicate answers "is it running out", and UNKNOWN is not
    yes. The unknown-ness is visible on the row itself (`days_to_zero: null`),
    which is where it belongs; an alert that fires on ignorance is noise, and
    noise is how the last one got ignored.
    """
    bal = row.get("funded_balance_usd")
    if bal is None:
        return False
    if bal <= 0:
        return True
    dtz = row.get("days_to_zero")
    return dtz is not None and dtz <= BALANCE_ALERT_DAYS


def run_balance_depletion_alerts(s3: Any, period: str, rows: list[dict]) -> dict:  # pyright: ignore[reportExplicitAny, reportMissingTypeArgument, reportUnknownParameterType]  # untyped SDK object; bare dicts pre-date the strict gate
    """Rising-edge alert pass for prepaid accounts approaching zero
    (config-I6613, from the 2026-08-05..08 DeepSeek exhaustion).

    Deliberately a MIRROR of :func:`run_over_budget_alerts` — same rising-edge
    semantics, same per-period state object, same never-raises posture — rather
    than a second notification mechanism. It differs in exactly two ways, both
    forced by the failure it exists for:

    * **severity=critical, not warning.** An over-budget month is a number to
      look at. An unfunded account is every routed lane down at once, and the
      lanes cannot report it — they die on the 402 before they can.
    * **A separate state namespace** (``balance:``-prefixed keys), so a
      provider can be simultaneously over budget and running dry without
      either flag suppressing the other. They are different questions: one is
      "spending too fast", the other is "about to stop working".

    Re-arms when the account is topped up, so a second depletion in the same
    month alerts again.
    """
    try:
        state = _load_alert_state(s3, period)
        prev = state.get("providers", {})
        merged = dict(prev)
        alerted: list[str] = []
        for row in rows:
            state_key = f"balance:{row['key']}"
            depleting = _is_depleting(row)
            merged[state_key] = depleting
            if depleting and not prev.get(state_key, False):
                if _alert_balance_depletion(row, period):
                    alerted.append(row["key"])
        _save_alert_state(s3, period, merged)
        return {"alerted": alerted}
    except Exception as exc:  # noqa: BLE001 — notification-only; never masks the rollup
        logger.warning("balance-depletion alert pass failed (non-fatal, rollup unaffected): %s", exc)
        return {"alerted": [], "error": str(exc)[:300]}


def _load_ssm(names: list[str]) -> dict[str, str]:
    """Batch-read SSM params; missing names are simply absent from the result
    (each consumer then reports its own row as not_configured)."""
    ssm = boto3.client("ssm", region_name=REGION)
    out: dict[str, str] = {}
    for i in range(0, len(names), 10):
        resp = ssm.get_parameters(Names=names[i:i + 10], WithDecryption=True)
        for p in resp.get("Parameters", []):
            out[p["Name"]] = p["Value"]
        if resp.get("InvalidParameters"):
            logger.info("SSM params not present (rows degrade to not_configured): %s",
                        resp["InvalidParameters"])
    return out


# ---------------------------------------------------------------------------
# Provider adapters
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# AWS: the billing export, never Cost Explorer (alpha-engine-config-I12168)
# ---------------------------------------------------------------------------
#
# Every AWS figure this Lambda publishes is read from the CUR 2.0 billing
# export's parquet files. The account makes ZERO Cost Explorer calls: AWS
# Support processes the I10389 $441.67 credit only once they have stopped
# (Brian, 2026-10-08). The output schema is unchanged — `all_services_usd`,
# `top_services_usd` and `daily_by_system` carry the same keys, spelled the
# same way, so the console, aws_spend_monitor.py and crucible's dollar gates
# read this file exactly as before.
#
# Measured 2026-10-08 against the Cost Explorer reading of the same morning:
# per-service figures agree to the cent on every fully-posted day, and the
# per-`system` daily series matches day for day; the only differences were
# the export being three hours FRESHER.

def _list_cur_period(s3: Any, period: str) -> list[dict]:  # pyright: ignore[reportExplicitAny, reportMissingTypeArgument, reportUnknownParameterType]  # untyped SDK object; bare dicts pre-date the strict gate
    """The parquet objects for one billing period (``YYYY-MM``), sorted."""
    prefix = f"{CUR_DATA_PREFIX}/BILLING_PERIOD={period}/"
    out: list[dict] = []
    token = None
    while True:
        kw = {"Bucket": CUR_BUCKET, "Prefix": prefix}
        if token:
            kw["ContinuationToken"] = token
        resp = s3.list_objects_v2(**kw)
        out += [o for o in resp.get("Contents", []) if o["Key"].endswith(".parquet")]
        if not resp.get("IsTruncated"):
            return sorted(out, key=lambda o: o["Key"])
        token = resp["NextContinuationToken"]


def read_cur_period(s3: Any, period: str, columns: tuple[str, ...]) -> dict | None:  # pyright: ignore[reportExplicitAny, reportMissingTypeArgument, reportUnknownParameterType]  # untyped SDK object; bare dicts pre-date the strict gate
    """Every line of one billing period, or None when the export has not
    written that period yet.

    Returns ``{"rows": [...], "refreshed_at": <newest object LastModified>}``.
    A period whose files lack a requested column (the service columns were
    added to the export on 2026-10-02; 2026-09 has none) raises
    :class:`CurColumnsMissing`, never an empty answer.
    """
    objects = _list_cur_period(s3, period)
    if not objects:
        return None
    rows: list[dict] = []
    for obj in objects:
        body = s3.get_object(Bucket=CUR_BUCKET, Key=obj["Key"])["Body"].read()
        try:
            rows += cur_parquet.read_rows(body, list(columns))
        except KeyError as exc:
            raise CurColumnsMissing(
                f"billing export period {period} has no column(s) {exc.args[0]}") from None
    refreshed = max(o["LastModified"] for o in objects)
    return {"rows": rows, "refreshed_at": refreshed}


class CurColumnsMissing(RuntimeError):
    """The export's files for a period do not carry a column this read needs."""


def _usage_day(row: dict) -> str:
    ts = row.get(CUR_USAGE_START)
    return ts.strftime("%Y-%m-%d") if ts is not None else ""


def service_for(product: str | None, usage_type: str | None, line_type: str | None) -> str:
    """The Cost Explorer SERVICE name one export line bills under.

    EXPENSE_BUDGETS.yaml keys every AWS budget line on these names, and the
    console and aws_spend_monitor.py read them, so the export's product codes
    are translated back rather than every consumer re-keyed. Mirrors
    alpha-engine-config ``scripts/aws_spend_cur.py::service_for``; a code
    missing from the map is published under its raw code, which the monitor
    grades `unbudgeted` — loud, never dropped.
    """
    if line_type == "Tax":
        return "Tax"
    if line_type == "SavingsPlanRecurringFee":
        return "Savings Plans for AWS Compute usage"
    product = product or "(none)"
    if product == "AmazonEC2":
        ut = usage_type or ""
        return (EC2_COMPUTE if any(m in ut for m in _EC2_COMPUTE_MARKERS)
                else "EC2 - Other")
    return PRODUCT_TO_SERVICE.get(product, product)


def _estimated(day: str, today: date) -> bool:
    """Whether a day's figures may still move.

    The export's selected columns carry no finalisation flag. Days of the open
    billing period always may; the prior period stays provisional through the
    5th, by which AWS has finalised the month's bill. Crucible reads a closed
    month only on the 1st-3rd, so it keeps treating that read as PROVISIONAL,
    as it did when the flag came from Cost Explorer.
    """
    d = date.fromisoformat(day)
    if (d.year, d.month) == (today.year, today.month):
        return True
    prior = (today.replace(day=1) - timedelta(days=1))
    return (d.year, d.month) == (prior.year, prior.month) and today.day <= CUR_FINALISED_BY_DAY


def _periods_between(start: date, end: date) -> list[str]:
    """Billing periods (``YYYY-MM``) touched by ``[start, end)``."""
    out, cur = [], start.replace(day=1)
    while cur < end:
        out.append(cur.strftime("%Y-%m"))
        cur = (cur.replace(day=28) + timedelta(days=4)).replace(day=1)
    return out


def _daily_by_system_window(now: datetime) -> tuple[str, str]:
    """``[start, end)`` for the per-system daily series: ``end`` is today (UTC,
    exclusive) and ``start`` is the earlier of the prior calendar month's 1st
    and ``DAILY_BY_SYSTEM_MIN_DAYS`` ago."""
    today = now.date()
    prior_month_start = (today.replace(day=1) - timedelta(days=1)).replace(day=1)
    start = min(prior_month_start, today - timedelta(days=DAILY_BY_SYSTEM_MIN_DAYS))
    return start.isoformat(), today.isoformat()


def collect_aws_daily_by_system(s3: Any, now: datetime) -> dict:  # pyright: ignore[reportExplicitAny, reportMissingTypeArgument, reportUnknownParameterType]  # untyped SDK object; bare dicts pre-date the strict gate
    """DAILY unblended cost per ``system`` tag value, from the export's
    ``resource_tags_user_system`` column (alpha-engine-config-I11707's series,
    I12168's source).

    The tag column exists because `system` is an ACTIVATED cost-allocation
    tag — the same condition Cost Explorer's tag grouping needed — so the
    per-system split is the one Cost Explorer returned, not an approximation.
    The untagged remainder is published under ``UNTAGGED_SYSTEM`` so a day's
    groups still sum to the account total.

    Only days the export has POSTED are published: a day after the newest
    usage day in the export carries nothing but forward-dated Savings Plan
    fees, and publishing it would read as a $0.36 day. Crucible asks for that
    day, finds none, and grades UNMEASURABLE — never cheap. ``complete`` is
    false when a billing period inside the window has no export at all.
    """
    start_s, end_s = _daily_by_system_window(now)
    start, end = date.fromisoformat(start_s), date.fromisoformat(end_s)
    by_day: dict[str, dict[str, float]] = {}
    complete = True
    read_periods: set[str] = set()
    for period in _periods_between(start, end):
        got = read_cur_period(s3, period, (CUR_COST, CUR_USAGE_START, CUR_SYSTEM_TAG))
        if got is None:
            complete = False
            continue
        read_periods.add(period)
        for r in got["rows"]:
            day = _usage_day(r)
            if not (start_s <= day < end_s):
                continue
            system = r.get(CUR_SYSTEM_TAG) or UNTAGGED_SYSTEM
            per = by_day.setdefault(day, {})
            per[system] = per.get(system, 0.0) + float(r.get(CUR_COST) or 0.0)
    newest = _newest_posted_day(s3, now)
    days = []
    d = start
    while d < end:
        key = d.isoformat()
        if key > newest:
            break
        if key[:7] not in read_periods:
            # No export for this period: its days are absent, never $0.
            d += timedelta(days=1)
            continue
        by_system = by_day.get(key, {})
        days.append({
            "date": key,
            "estimated": _estimated(key, now.date()),
            "by_system_usd": {k: round(v, 6) for k, v in sorted(by_system.items())},
        })
        d += timedelta(days=1)
    return {
        "tag_key": SPEND_TAG_KEY,
        "untagged_key": UNTAGGED_SYSTEM,
        "start": start_s,
        "end": end_s,
        "complete": complete,
        "posted_through": newest,
        "source": "billing_export",
        "days": days,
    }


# ---------------------------------------------------------------------------
# cost_allocation.v1 (alpha-engine-config-I12026, producer slice 1)
# ---------------------------------------------------------------------------
#
# Consumer: crucible `crucible/cost_allocation.py::CostAllocation` and
# `crucible/schemas/cost_allocation.v1.json` (pinned here as
# fixtures/cost_allocation.v1.schema.json). Phase 4 grades the scope
# COST_ALLOCATION_SCOPE = harness + trader + allocated shared services.
#
# This slice emits the record from the series above ONLY: no new billing read,
# no Cost Explorer call. What that series can attribute, it attributes; what it
# cannot, it says. Today that means:
#
# * harness: every `system` tag value in COST_ALLOCATION_HARNESS_SYSTEMS, as
#   a direct member of the canonical scope;
# * trader: every `system` tag value in COST_ALLOCATION_TRADER_SYSTEMS, as a
#   direct member of the canonical scope (slice 2). The trader host and its
#   volumes were tagged `system=crucible-trader` on 2026-10-25, so the export
#   separates trader cost from that day on. Before it, trader cost sits inside
#   the untagged remainder and is NOT backfilled -- tags are never fabricated
#   for history, so those days carry no trader member;
# * shared: every `system` tag value in COST_ALLOCATION_SHARED_SYSTEMS is
#   IDENTIFIED as a `shared` member, but stays in its own scope. Those
#   resources serve the whole fleet, and moving any of their cost into the
#   canonical scope needs a declared usage-based apportionment that does not
#   exist yet. Untagged shared services (storage, logs, CloudTrail,
#   commitments, tax, credits) remain in the untagged remainder;
# * every other tagged system: a direct `other` member under its own scope;
# * the untagged remainder: `unallocated`, never assigned to anyone.
#
# A component is listed in `covered_components` only when EVERY emitted day
# carries a canonical-scope member for it, because the consumer requires daily
# coverage and a partial window must not read as a covered one. So today
# `covered_components` is ["harness"], `inventory_complete` is false, and the
# consumer refuses the record exactly as it refuses an absent one: phase 4
# stays UNMEASURABLE, now with the reason on the record. Each day's members
# still conserve that day's account total, so the record is already the
# ledger the later slices refine.

COST_ALLOCATION_SCHEMA = "cost_allocation.v1"
COST_ALLOCATION_SCOPE = "crucible-and-trader"
COST_ALLOCATION_HARNESS_SYSTEMS = ("crucible-v2",)
COST_ALLOCATION_TRADER_SYSTEMS = ("crucible-trader",)
COST_ALLOCATION_SHARED_SYSTEMS = ("shared",)
COST_ALLOCATION_UNALLOCATED_SCOPE = "unallocated"
COST_ALLOCATION_INVENTORY_EVIDENCE = (
    "billing_export daily_by_system only (alpha-engine-config-I12026 slice 2): harness = "
    "system tag in COST_ALLOCATION_HARNESS_SYSTEMS; trader = system tag in "
    "COST_ALLOCATION_TRADER_SYSTEMS, present only from the day the trader host was tagged "
    "(earlier trader cost is inside the untagged remainder, not backfilled); shared = system "
    "tag in COST_ALLOCATION_SHARED_SYSTEMS, identified but not apportioned to the canonical "
    "scope (no declared usage-based method yet); untagged shared services (storage, logs, "
    "CloudTrail, commitments, tax, credits) are not yet allocated; untagged remainder "
    "published as unallocated; a component is covered only when every day carries it"
)


def _system_scope(system: str) -> str:
    return f"system:{system}"


def build_cost_allocation(series: dict) -> dict:
    """The ``cost_allocation.v1`` record for one ``daily_by_system`` series.

    One member per (day, system): a canonical-scope ``direct`` member for a
    harness or trader system, a ``shared`` member in its own scope for a
    shared system, a ``direct`` ``other`` member for any other tagged system,
    and an ``unallocated`` member for the untagged remainder. A component is
    in ``covered_components`` only when every day carries a canonical-scope
    member for it. A day with no
    billed rows carries one evidenced zero ``unallocated`` member, because a
    day needs a member to state that it was read. Each day's ``account_usd``
    is the exact sum of that day's series, so the members conserve it.

    Raises ``ValueError`` on a non-finite amount or a repeated day: a
    record that cannot reconcile is not published.
    """
    import math

    tag_key = series.get("tag_key") or SPEND_TAG_KEY
    untagged = series.get("untagged_key") or UNTAGGED_SYSTEM
    days_out = []
    scopes = {COST_ALLOCATION_SCOPE}
    seen_days: set[str] = set()
    for day in series.get("days") or []:
        date_s = day["date"]
        if date_s in seen_days:
            raise ValueError(f"daily_by_system repeats {date_s}")
        seen_days.add(date_s)
        by_system = day.get("by_system_usd") or {}
        members = []
        for system, usd in sorted(by_system.items()):
            usd = float(usd)
            if not math.isfinite(usd):
                raise ValueError(f"daily_by_system {date_s} carries a non-finite amount")
            evidence = f"billing_export daily_by_system {date_s} {tag_key}={system}"
            if system == untagged:
                member = {"id": f"unallocated:{system}", "scope": COST_ALLOCATION_UNALLOCATED_SCOPE,
                          "component": "unallocated", "kind": "unallocated"}
            elif system in COST_ALLOCATION_HARNESS_SYSTEMS:
                member = {"id": f"harness:{system}", "scope": COST_ALLOCATION_SCOPE,
                          "component": "harness", "kind": "direct"}
            elif system in COST_ALLOCATION_TRADER_SYSTEMS:
                member = {"id": f"trader:{system}", "scope": COST_ALLOCATION_SCOPE,
                          "component": "trader", "kind": "direct"}
            elif system in COST_ALLOCATION_SHARED_SYSTEMS:
                member = {"id": f"shared:{system}", "scope": _system_scope(system),
                          "component": "shared", "kind": "shared"}
            else:
                member = {"id": f"other:{system}", "scope": _system_scope(system),
                          "component": "other", "kind": "direct"}
            member.update({"usd": usd, "evidence": evidence})
            scopes.add(member["scope"])
            members.append(member)
        if not members:
            members.append({
                "id": "unallocated:no-billed-rows", "scope": COST_ALLOCATION_UNALLOCATED_SCOPE,
                "component": "unallocated", "kind": "unallocated", "usd": 0.0,
                "evidence": f"billing_export daily_by_system {date_s}: no billed rows",
            })
            scopes.add(COST_ALLOCATION_UNALLOCATED_SCOPE)
        days_out.append({
            "date": date_s,
            "account_usd": math.fsum(float(v) for v in by_system.values()),
            "members": members,
        })
    if not days_out:
        raise ValueError("daily_by_system has no days to allocate")
    covered = [
        component for component in ("harness", "trader", "shared")
        if all(any(m["scope"] == COST_ALLOCATION_SCOPE and m["component"] == component
                   for m in day["members"]) for day in days_out)
    ]
    return {
        "schema_version": COST_ALLOCATION_SCHEMA,
        "inventory_complete": False,
        "inventory_evidence": COST_ALLOCATION_INVENTORY_EVIDENCE,
        "covered_components": covered,
        "declared_scopes": sorted(scopes),
        "days": days_out,
    }


def _newest_posted_day(s3: Any, now: datetime) -> str | None:  # pyright: ignore[reportExplicitAny]  # untyped SDK object
    """The newest usage day in the open period carrying real usage (line type
    ``Usage``), before today."""
    period = now.strftime("%Y-%m")
    newest = None
    try:
        got = read_cur_period(s3, period, (CUR_USAGE_START, CUR_LINE_TYPE))
    except CurColumnsMissing:
        got = None
    if got:
        today = now.date().isoformat()
        days = [_usage_day(r) for r in got["rows"]
                if r.get(CUR_LINE_TYPE) == "Usage" and _usage_day(r) < today]
        newest = max(days) if days else None
    if newest is None:
        # Nothing posted in the open period yet: the newest posted day is the
        # end of the prior period, which is closed.
        newest = (now.date().replace(day=1) - timedelta(days=1)).isoformat()
    return newest


def _unblended_by_service(rows: list[dict], start: str, end: str) -> dict[str, float]:
    """Sum export lines with a usage day in ``[start, end)`` by Cost Explorer
    service name. Savings Plan covered usage and its negation cancel by
    construction and are skipped, as Cost Explorer's unblended view nets them."""
    by_service: dict[str, float] = {}
    for r in rows:
        if r.get(CUR_LINE_TYPE) in _CUR_NETTING_LINE_TYPES:
            continue
        day = _usage_day(r)
        if not (start <= day < end):
            continue
        svc = service_for(r.get(CUR_PRODUCT), r.get(CUR_USAGE_TYPE), r.get(CUR_LINE_TYPE))
        by_service[svc] = by_service.get(svc, 0.0) + float(r.get(CUR_COST) or 0.0)
    return by_service


def _attach_daily_by_system(row: dict, s3: Any, now: datetime) -> None:  # pyright: ignore[reportExplicitAny, reportMissingTypeArgument, reportUnknownParameterType]  # untyped SDK object; bare dicts pre-date the strict gate
    """Adds ``detail.daily_by_system`` to the AWS row, or
    ``detail.daily_by_system_error`` when the export could not answer.

    A failure here degrades only this field -- the month-to-date row is still
    true -- and its consumer (crucible's dollar gates) renders a missing
    series UNMEASURABLE.
    """
    try:
        row["detail"]["daily_by_system"] = collect_aws_daily_by_system(s3, now)
    except Exception as exc:  # noqa: BLE001 — recorded on the row, see docstring
        logger.info("billing-export daily-by-system unavailable: %s", exc)
        row["detail"]["daily_by_system_error"] = f"{type(exc).__name__}: {exc}"[:300]
        return
    # alpha-engine-config-I12026: the allocation record rides the same row,
    # so it is written atomically with the series it allocates. A failure
    # degrades only this optional field; its consumer reads absence as
    # UNMEASURABLE, never as a cheaper scope.
    try:
        row["detail"]["cost_allocation"] = build_cost_allocation(row["detail"]["daily_by_system"])
    except Exception as exc:  # noqa: BLE001 — recorded on the row, see above
        logger.info("cost_allocation unavailable: %s", exc)
        row["detail"]["cost_allocation_error"] = f"{type(exc).__name__}: {exc}"[:300]


def collect_aws(mw: dict, budgets: dict, s3: Any=None) -> dict:  # pyright: ignore[reportExplicitAny, reportMissingTypeArgument, reportUnknownParameterType]  # untyped SDK object; bare dicts pre-date the strict gate
    s3 = boto3.client("s3", region_name=REGION) if s3 is None else s3
    now = _now_utc()
    start = mw["start"].strftime("%Y-%m-%d")
    today = now.strftime("%Y-%m-%d")
    row = _row("aws", "AWS", source="billing_export")
    got = read_cur_period(s3, mw["period"], CUR_SERVICE_COLUMNS)
    if got is None:
        if now.day == 1:
            # The export writes a new period within the first day; until it
            # does, the month genuinely has nothing posted.
            row.update(mtd_cost_usd=0.0, detail={},
                       note="month just started — billing export has no period yet")
            _attach_daily_by_system(row, s3, now)
            return _finish_usd_row(row, mw, _budget_usd(budgets, "aws"))
        raise RuntimeError(
            f"billing export has no files for {mw['period']} on day {now.day} — "
            f"s3://{CUR_BUCKET}/{CUR_DATA_PREFIX}/BILLING_PERIOD={mw['period']}/ is "
            "empty, so this is no number, not $0")
    age_h = (now - got["refreshed_at"]).total_seconds() / 3600.0
    if age_h > CUR_MAX_AGE_HOURS:
        # A stale export would be republished under a fresh `as_of`, and
        # every consumer grades freshness on `as_of`. Fail the row instead.
        raise RuntimeError(
            f"billing export for {mw['period']} last refreshed {age_h:.1f}h ago "
            f"(> {CUR_MAX_AGE_HOURS}h): the export has stopped, so these figures "
            "would be stale behind a fresh as_of")
    newest = _newest_posted_day(s3, now)
    # MTD over the POSTED days only, never past today: the export books the
    # Savings Plan fee for every remaining day of the month in advance.
    end = min(today, (date.fromisoformat(newest) + timedelta(days=1)).isoformat())
    end = max(end, start)
    by_service = _unblended_by_service(got["rows"], start, end)
    mtd = round(sum(by_service.values()), 2)
    # EVERY service, not the top 8 (2026-09-20: seven budget lines fell below
    # the 8th-largest service and had to be reasoned rather than measured).
    # `top_services_usd` is KEPT because the console Expenses page and
    # aws_spend_monitor.py both read that key.
    top = dict(sorted(by_service.items(), key=lambda kv: -kv[1])[:8])
    row.update(mtd_cost_usd=mtd,
               detail={"top_services_usd": {k: round(v, 2) for k, v in top.items()},
                       "all_services_usd": {k: round(v, 4)
                                            for k, v in sorted(by_service.items(),
                                                               key=lambda kv: -kv[1])},
                       "service_count": len(by_service),
                       "export_refreshed_at": got["refreshed_at"].isoformat(),
                       "posted_through": newest if newest >= start else None},
               note="AWS billing export (CUR 2.0); lags ~24h, refreshed up to 3x/day")
    # Month-end projection from THIS month's posted usage (Brian 2026-10-02):
    # MTD over the posted days, extended to the whole month.
    covered_days = (date.fromisoformat(end) - date.fromisoformat(start)).days
    if mtd > 0 and covered_days > 0:
        observed_frac = covered_days * 86400.0 / mw["total_seconds"]
        row["projected_month_end_usd"] = round(mtd / observed_frac, 2)
        row["detail"]["projection_source"] = "mtd_run_rate"
        row["detail"]["projection_basis"] = (
            f"${mtd:.2f} over {covered_days} posted day(s) of "
            f"{round(mw['total_seconds'] / 86400)}")
    else:
        # Nothing posted yet. No projection rather than $0: an unposted month
        # is not a cheap one, and $0 would grade "under".
        row["detail"]["projection_source"] = "pending_no_usage_posted"
    _attach_daily_by_system(row, s3, now)
    _finish_usd_row(row, mw, _budget_usd(budgets, "aws"))
    if row["detail"]["projection_source"] == "pending_no_usage_posted":
        row["projected_month_end_usd"] = None
        row["pace"] = None
    return row


def _bucket_in_month(bucket: dict, month_start: datetime) -> bool:
    """True when a cost_report daily bucket starts on/after ``month_start``.
    Only consulted for the widened first-of-month read
    (alpha-engine-config-I11900), whose extra leading bucket belongs to the
    PRIOR month. A bucket with no parseable ``starting_at`` raises rather
    than guessing: counting it could add a whole prior-month day to MTD,
    dropping it could hide spend, and a raise surfaces as ``provider_failed``.
    """
    raw = bucket.get("starting_at")
    if not raw:
        raise RuntimeError(f"cost_report bucket without starting_at: {sorted(bucket)}")
    start = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
    if start.tzinfo is None:
        start = start.replace(tzinfo=timezone.utc)
    return start >= month_start


def collect_anthropic(mw: dict, budgets: dict, secrets: dict, s3: Any, *,  # pyright: ignore[reportExplicitAny, reportMissingTypeArgument, reportUnknownParameterType]  # untyped SDK object; bare dicts pre-date the strict gate
                      end: datetime | None = None, last_day: int | None = None) -> dict:
    """``end``/``last_day`` default to the live current-month read (open-ended
    Admin API window; fallback loop runs through "today"). Reconciliation
    (``reconcile_anthropic``) passes both bounded to the CLOSED prior month so
    this same adapter — same parsing, same fallback — re-queries a finalized
    window instead of duplicating either code path."""
    row = _row("anthropic_api", "Anthropic API")
    admin_key = secrets.get(SSM_ANTHROPIC_ADMIN)
    if admin_key:
        month_start = mw["start"]
        query_start = month_start
        # alpha-engine-config-I10013: the Admin API 400s with "Invalid date
        # range: ending date must be after starting date" whenever
        # ending_at is omitted and no full day has elapsed since
        # starting_at — measured live at 00:15 AND 12:15 UTC on 2026-08-01
        # and 2026-09-01 (both scheduled `_collect` runs that day), never on
        # any other date. starting_at is always the 1st of the CURRENT
        # month, so on that one calendar day the window's only bucket is
        # still in progress and an unbounded query resolves to zero width.
        # Always send an explicit ending_at, strictly after starting_at: the
        # closed reconciliation boundary when `end` is given (prior-month
        # read), otherwise the start of TOMORROW relative to `now` — never
        # "today" — so the range can never collapse to zero width even
        # seconds into a new month, at any month boundary (including
        # Dec -> Jan).
        #
        # Also renamed from `ending_before`: the current Admin API (verified
        # live 2026-09-21 against platform.claude.com/docs/en/api/beta/
        # organization/cost_report/retrieve) documents the param as
        # `ending_at`, not `ending_before` — the old name was simply never
        # sent when `end` was None, which is the common (non-reconciliation)
        # path and why this went unnoticed until the zero-width case above.
        #
        # alpha-engine-config-I11900: that fix was necessary but NOT
        # sufficient. On 2026-10-01 both runs still 400'd with the identical
        # message on the FIRST request, carrying exactly the range this code
        # built (starting_at=2026-10-01, ending_at=2026-10-02). The API
        # clamps `ending_at` to the last COMPLETED daily bucket, so while the
        # month's first day is in progress every range that starts at the
        # month's start collapses to zero width, whatever `ending_at` says.
        # So on that day the live read starts ONE DAY EARLIER (a completed
        # bucket, so the range is non-empty) and keeps only buckets that
        # start inside this month: MTD reads 0.00 from the API, which is what
        # the API itself holds for this month until the 1st completes -- the
        # same in-progress-day exclusion every other day of the month gets.
        if end is not None:
            ending = end
        else:
            now_ref = mw.get("now") or _now_utc()
            today = now_ref.replace(hour=0, minute=0, second=0, microsecond=0)
            ending = today + timedelta(days=1)
            if today <= month_start:
                query_start = month_start - timedelta(days=1)
        starting = query_start.strftime("%Y-%m-%dT00:00:00Z")
        widened = query_start < month_start
        url = ("https://api.anthropic.com/v1/organizations/cost_report"
               f"?starting_at={starting}&limit=31"
               f"&ending_at={ending.strftime('%Y-%m-%dT00:00:00Z')}")
        headers = {"x-api-key": admin_key, "anthropic-version": "2023-06-01"}
        total, page, pages = 0.0, None, 0
        while pages < 10:
            doc = _http_json(url + (f"&page={page}" if page else ""), headers)
            for bucket in doc.get("data", []):
                if widened and not _bucket_in_month(bucket, month_start):
                    continue
                for res in bucket.get("results", []):
                    # cost_report `amount` is in CENTS (currency minor units),
                    # not dollars — verified live 2026-07-20 against list
                    # prices: 9.8M Haiku input tokens reported amount=981.60
                    # (= $9.82 at $1/MTok), uniformly 100x across every line
                    # item. Summing as USD overstated the row 100x
                    # (alpha-engine-config-I2840).
                    total += float(res.get("amount", 0) or 0) / 100.0
            pages += 1
            if not doc.get("has_more"):
                break
            page = doc.get("next_page")
        row.update(mtd_cost_usd=round(total, 2), source="admin_api")
        return _finish_usd_row(row, mw, _budget_usd(budgets, "anthropic_api"))
    # Fallback: research-fleet client telemetry (per-call JSONL, cost_usd per row).
    total, n_days = 0.0, 0
    last_day = last_day if last_day is not None else _now_utc().day
    paginator = s3.get_paginator("list_objects_v2")
    for day in range(1, last_day + 1):
        date_str = f"{mw['period']}-{day:02d}"
        for page_ in paginator.paginate(Bucket=BUCKET,
                                        Prefix=f"{COST_RAW_PREFIX}{date_str}/"):
            for obj in page_.get("Contents", []):
                n_days += 1
                body = s3.get_object(Bucket=BUCKET, Key=obj["Key"])["Body"].read()
                for line in body.splitlines():
                    if not line.strip():
                        continue
                    rec = json.loads(line)
                    total += float(rec.get("cost_usd") or 0)
    row.update(
        mtd_cost_usd=round(total, 2), source="client_telemetry",
        note=("research-fleet client telemetry only (excludes morning-signal "
              "and other API consumers) — add SSM "
              f"{SSM_ANTHROPIC_ADMIN} for authoritative org-wide Admin-API costs"),
        detail={"cost_raw_objects": n_days},
    )
    return _finish_usd_row(row, mw, _budget_usd(budgets, "anthropic_api"))


def collect_openrouter(mw: dict, budgets: dict, secrets: dict,
                       counters: dict, baseline: dict) -> dict:
    row = _row("openrouter", "OpenRouter", source="credits_diff")
    if SSM_OPENROUTER not in secrets:
        row.update(status="not_configured", error=f"SSM {SSM_OPENROUTER} missing")
        return row
    usage_now = counters["openrouter_total_usage"]
    remaining = counters["openrouter_credits_remaining"]
    row["detail"] = {"lifetime_usage_usd": round(usage_now, 4),
                     "credits_remaining_usd": round(remaining, 4)}
    row = _diff_row(row, mw, budgets, "openrouter", usage_now, baseline,
                    "openrouter_total_usage")
    # config-I6613 — prepaid credits. Kept in `detail` too for the console's
    # existing read, but the depletion signal reads the first-class field.
    return _stamp_funded_balance(row, mw, remaining)


def collect_deepseek(mw: dict, budgets: dict, secrets: dict,
                     counters: dict, baseline: dict) -> dict:
    row = _row("deepseek", "DeepSeek", source="balance_diff")
    if SSM_DEEPSEEK not in secrets:
        row.update(status="not_configured", error=f"SSM {SSM_DEEPSEEK} missing")
        return row
    bal = counters["deepseek_balance"]
    row["detail"] = {"balance": round(bal, 4), "currency": counters["deepseek_currency"]}
    # Spend counter = -balance (balance falls as credit is consumed); a top-up
    # mid-month shows as negative spend — clamped to 0 with a note, since the
    # collector cannot see top-up events.
    row = _diff_row(row, mw, budgets, "deepseek", -bal, baseline, "deepseek_neg_balance")
    if row.get("mtd_cost_usd") == 0.0 and row["status"] == "ok":
        row["note"] = (row.get("note") or "") + " (top-ups mid-month can mask spend)"
    # config-I6613. Note the interaction with the clamp above: a mid-month
    # top-up shows as zero MTD spend, which makes the burn unmeasurable and
    # days_to_zero None — UNKNOWN, not infinite runway. That is the correct
    # reading; the balance itself is still reported and a zero balance still
    # alerts on its own.
    return _stamp_funded_balance(row, mw, bal)


def _diff_row(row: dict, mw: dict, budgets: dict, key: str, counter_now: float,
              baseline: dict, counter_key: str) -> dict:
    base = baseline.get("counters", {}).get(counter_key)
    base_ts = baseline.get("as_of", {}).get(counter_key)
    if base is None:
        row.update(mtd_cost_usd=0.0,
                   note="baseline established this run — MTD accrues from today")
        return _finish_usd_row(row, mw, _budget_usd(budgets, key))
    mtd = round(max(counter_now - float(base), 0.0), 4)
    observed = mw["elapsed_frac"]
    if base_ts:
        base_dt = datetime.fromisoformat(base_ts)
        observed = max((mw.get("now", _now_utc()) - base_dt).total_seconds() / mw["total_seconds"], 0.0)
        if (base_dt - mw["start"]).total_seconds() > 3600:
            row["note"] = f"measured since {base_dt:%Y-%m-%d} baseline (mid-month start)"
    row.update(mtd_cost_usd=mtd)
    return _finish_usd_row(row, mw, _budget_usd(budgets, key), observed_frac=observed)


NEON_TRANSFER_FREE_GB = 500.0
NEON_TRANSFER_OVERAGE_USD_PER_GB = 0.10
# Neon Launch plan pricing (neon.com/pricing, verified live 2026-07-17 and
# re-verified 2026-07-31): no flat monthly fee ("pay for what you use, no
# monthly minimum").
NEON_COMPUTE_USD_PER_CU_HOUR = 0.106
NEON_STORAGE_USD_PER_GB_MONTH = 0.35
NEON_EXTRA_BRANCH_USD_PER_MONTH = 1.50
# ``extra_branches_month`` is reported in BRANCH-HOURS of ALL child branches,
# and the plan allowance is subtracted before billing (neon.com/docs/guides/
# consumption-metrics: "branch-hours | branch-months | All child branches per
# hour (subtract plan allowance before billing)"). Pricing the raw value as
# branch-months overstated it ~730x: on 2026-11-07 crucible-state's 44
# branch-hours (about one child branch for a day and a half) were billed as
# $66 and paged the budget CRITICAL. Launch includes 10 branches per project;
# one is the root, so 9 CHILD branches are free.
NEON_HOURS_PER_MONTH = 730.0
NEON_INCLUDED_CHILD_BRANCHES = 9

# The consumption-history **v2** endpoints ARE available on Launch (verified
# live 2026-07-31 against both fleet projects) — only the v1
# ``/consumption_history/account`` family is Scale-plan-only, which is what
# this adapter previously probed before concluding compute and storage were
# unpriceable (config#2913's residue). v2 returns the metrics Neon states
# "align with usage-based billing and match your invoice"
# (neon.com/docs/guides/consumption-metrics), so every line item on the row
# below is a real charge, not an estimate.
NEON_CONSUMPTION_V2_URL = "https://console.neon.tech/api/v2/consumption_history/v2/projects"
NEON_COMPUTE_METRIC = "compute_unit_seconds"
NEON_TRANSFER_METRIC = "public_network_transfer_bytes"
NEON_BRANCHES_METRIC = "extra_branches_month"
# Storage is billed as the SUM of four separate metrics; a project missing one
# (no snapshots, no child branches) simply omits it from the response.
NEON_STORAGE_METRICS = ("root_branch_bytes_month", "child_branch_bytes_month",
                        "instant_restore_bytes_month", "snapshot_storage_bytes_month")
NEON_V2_METRICS = (NEON_COMPUTE_METRIC, NEON_TRANSFER_METRIC, NEON_BRANCHES_METRIC,
                   *NEON_STORAGE_METRICS)
# Unit conversions, both magnitude-verified against live values 2026-07-31:
#   compute_unit_seconds → CU-hours: / 3600 (CPU time already weighted by
#     compute size — it is NOT wall-clock ``active_time_seconds``; the two
#     differ by the average CU size, measured 43277 vs 128088 on the RAG
#     project, i.e. ~0.34 CU).
#   *_bytes_month → GB-months: / 1e9. Cross-checked on metron-prod, which
#     existed for 5 of the period's 30 days at ~36 MB: root_branch_bytes_month
#     6_264_182 / 1e9 = 0.0063 GB-month ≈ 0.036 GB × (5/30). A byte-HOURS
#     reading (the wording used elsewhere in Neon's docs) would be off by 744x
#     and is ruled out by that check.
NEON_CU_SECONDS_PER_HOUR = 3600.0
NEON_BYTES_MONTH_PER_GB_MONTH = 1e9
_NEON_PRICING_NOTE = {
    "consumption_history_v2":
        "compute + storage + egress + branches priced from Neon's "
        "invoice-aligned consumption metrics (a bill, not an estimate)",
    "projects_api_fallback":
        "consumption-history v2 unreachable on this plan — $ covers "
        "data-transfer overage only; see detail.consumption_v2_error",
}


def _neon_rfc3339(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def neon_consumption_v2(headers: dict, org_id: str, start: datetime,
                        end: datetime) -> dict[str, dict[str, float]]:
    """``{project_id: {metric_name: total}}`` over ``[start, end)`` from the
    invoice-aligned v2 endpoint. Every period bucket in the window is summed,
    so a plan change mid-window (which opens a new ``period_id``) is included
    rather than silently dropping one side of it."""
    url = NEON_CONSUMPTION_V2_URL + "?" + urllib.parse.urlencode({
        "from": _neon_rfc3339(start), "to": _neon_rfc3339(end),
        "granularity": "monthly", "org_id": org_id,
        "metrics": ",".join(NEON_V2_METRICS)})
    doc = _http_json(url, headers)
    out: dict[str, dict[str, float]] = {}
    for proj in doc.get("projects", []):
        bucket = out.setdefault(proj.get("project_id") or "unknown", {})
        for period in proj.get("periods", []):
            for frame in period.get("consumption", []):
                for metric in frame.get("metrics", []):
                    value = metric.get("value")
                    if isinstance(value, (int, float)):
                        name = metric.get("metric_name")
                        bucket[name] = bucket.get(name, 0.0) + float(value)
    return out


def price_neon_project(metrics: dict[str, float],
                       period_hours: float | None = None) -> dict[str, float]:
    """Price ONE project's invoice-aligned metric bundle (pure — unit-tested).

    The 500 GB public-egress allowance is per PROJECT (neon.com/pricing):
    applying it to a fleet-wide sum would hide one project's overage behind
    another's headroom, which is the same shape as the 2026-07-16 lockout
    (one workload's burst invisible inside a shared counter)."""
    compute_cu_hours = metrics.get(NEON_COMPUTE_METRIC, 0.0) / NEON_CU_SECONDS_PER_HOUR
    storage_gb_month = sum(metrics.get(m, 0.0) for m in NEON_STORAGE_METRICS
                           ) / NEON_BYTES_MONTH_PER_GB_MONTH
    transfer_gb = metrics.get(NEON_TRANSFER_METRIC, 0.0) / 1e9
    # Branch-hours less the allowance over the hours measured, as months. With
    # no period length the allowance is not applied (an overstatement, never
    # an understatement).
    branch_hours = metrics.get(NEON_BRANCHES_METRIC, 0.0)
    allowance_hours = (NEON_INCLUDED_CHILD_BRANCHES * period_hours
                       if period_hours is not None else 0.0)
    extra_branch_months = max(0.0, branch_hours - allowance_hours) / NEON_HOURS_PER_MONTH
    compute_usd = compute_cu_hours * NEON_COMPUTE_USD_PER_CU_HOUR
    storage_usd = storage_gb_month * NEON_STORAGE_USD_PER_GB_MONTH
    transfer_usd = (max(0.0, transfer_gb - NEON_TRANSFER_FREE_GB)
                    * NEON_TRANSFER_OVERAGE_USD_PER_GB)
    branches_usd = extra_branch_months * NEON_EXTRA_BRANCH_USD_PER_MONTH
    return {
        "compute_cu_hours": round(compute_cu_hours, 3),
        "compute_cost_usd": round(compute_usd, 4),
        "storage_gb_month": round(storage_gb_month, 4),
        "storage_cost_usd": round(storage_usd, 4),
        "data_transfer_gb": round(transfer_gb, 3),
        "data_transfer_cost_usd": round(transfer_usd, 4),
        "extra_branch_months": round(extra_branch_months, 3),
        "extra_branches_cost_usd": round(branches_usd, 4),
        "total_cost_usd": round(compute_usd + storage_usd + transfer_usd + branches_usd, 4),
    }


def collect_neon(mw: dict, budgets: dict, secrets: dict) -> dict:
    """Real Neon bill from the invoice-aligned consumption-history v2 metrics.

    Every billed component — compute (CU-hours), storage (the four
    ``*_bytes_month`` metrics), public egress above the per-project 500 GB
    allowance, extra branches — is priced from the metrics Neon states match
    the invoice, per project, and summed. This supersedes the transfer-only
    estimate that preceded it: the v1 ``consumption_history`` endpoints ARE
    Scale-plan-only (that part of config#2913 held), but the **v2** endpoints
    are available on Launch, which is where compute and storage were hiding.

    The project-detail counters are still read for project names, the
    consumption-period bounds (Neon's period is NOT calendar-aligned — a plan
    change opens a fresh one) and the free-plan-fit transfer quota signal, and
    they are the fallback pricing source on plans where v2 is unreachable
    (Free), where the bill is $0 by construction and the quota — not $ — is
    the binding constraint.

    ``fixed_monthly_usd`` is deliberately NOT honored for this provider: the
    override exists for providers with no usable cost API, and a hardcoded
    figure silently outranking a real measurement is exactly the defect
    config#2913 was filed for (it shipped as $19/mo against a real ~$4/mo).
    A configured value is reported in ``detail.fixed_monthly_usd_ignored`` so
    the stale config is visible on the page rather than merely inert."""
    row = _row("neon", "Neon Postgres", source="consumption_history_v2")
    if SSM_NEON not in secrets:
        row.update(status="not_configured", error=f"SSM {SSM_NEON} missing")
        return row
    headers = {"Authorization": f"Bearer {secrets[SSM_NEON]}", "Accept": "application/json"}
    listing = _http_json("https://console.neon.tech/api/v2/projects", headers)

    projects: list[dict] = []
    org_ids: list[str] = []
    period_start = period_end = None
    for proj in listing.get("projects", []):
        detail = _http_json(
            f"https://console.neon.tech/api/v2/projects/{proj['id']}", headers)
        p = detail.get("project", {})
        org_id = p.get("org_id") or proj.get("org_id")
        if org_id and org_id not in org_ids:
            org_ids.append(org_id)
        transfer_bytes = (float(p["data_transfer_bytes"])
                          if isinstance(p.get("data_transfer_bytes"), (int, float)) else 0.0)
        projects.append({"id": proj["id"], "name": p.get("name", proj["id"]),
                         "org_id": org_id, "transfer_bytes": transfer_bytes})
        period_start = period_start or p.get("consumption_period_start")
        period_end = period_end or p.get("consumption_period_end")

    # Bill window = the WHOLE calendar month, not month-to-date: at monthly
    # granularity Neon truncates both bounds to month boundaries, so a `to` of
    # "now" collapses onto `from` and the request 400s with "'from' must be
    # before 'to'" (hit live 2026-07-31). The response only ever contains
    # consumption that has actually happened, so asking for the full month
    # returns MTD.
    window_end = mw["start"] + timedelta(seconds=mw["total_seconds"])
    metrics_by_project: dict[str, dict[str, float]] = {}
    pricing_source = "consumption_history_v2"
    v2_error = None
    for org_id in org_ids:
        try:
            metrics_by_project.update(
                neon_consumption_v2(headers, org_id, mw["start"], window_end))
        except RuntimeError as exc:
            # Free plan (or a future entitlement change) — the endpoint is
            # plan-gated. Named on the row, never silently treated as $0 spend.
            v2_error = str(exc)[:200]
            pricing_source = "projects_api_fallback"
            logger.warning("Neon consumption v2 unavailable for org %s: %s", org_id, exc)

    # Hours of the month measured so far, for the per-project branch allowance.
    measured_hours = (cast(float, mw["elapsed_frac"]) * cast(float, mw["total_seconds"])
                      / 3600.0)
    per_project = []
    priced_bundles: list[dict[str, float]] = []
    totals = {"compute_cu_hours": 0.0, "compute_cost_usd": 0.0,
              "storage_gb_month": 0.0, "storage_cost_usd": 0.0,
              "data_transfer_gb": 0.0, "data_transfer_cost_usd": 0.0,
              "extra_branch_months": 0.0, "extra_branches_cost_usd": 0.0,
              "total_cost_usd": 0.0}
    for proj in projects:
        # Fallback bundle carries transfer only: on the plans where v2 is
        # gated (Free) there IS no compute/storage charge, so a $0 line for
        # each is the true bill, not a silently-dropped component.
        bundle = metrics_by_project.get(
            proj["id"], {} if metrics_by_project
            else {NEON_TRANSFER_METRIC: proj["transfer_bytes"]})
        priced = price_neon_project(
            bundle, period_hours=measured_hours)
        priced_bundles.append(bundle)
        per_project.append({"project": proj["name"], **priced})
        for k in totals:
            totals[k] = round(totals[k] + priced[k], 4)

    # Transfer GB for the quota signal: the v2 public-transfer metric when we
    # have it, else the project-detail counter (which is what the free plan
    # meters against anyway) — both already folded into the totals above.
    transfer_gb = totals["data_transfer_gb"]
    quota_gb = float(secrets.get(SSM_NEON_QUOTA_GB, 0) or 0) or None

    # Two different denominators, deliberately:
    #   quota_frac — fraction of NEON's consumption period elapsed, for the
    #     GB-vs-quota projection (the free-plan-fit signal, config-I2790).
    #   cost_frac  — fraction of the CALENDAR month the measurement covers,
    #     for the $ projection, since a plan-change period start means the
    #     month's early days carry no billable data at all.
    quota_frac = mw["elapsed_frac"]
    cost_frac = mw["elapsed_frac"]
    if period_start and period_end:
        try:
            ps = datetime.fromisoformat(period_start.replace("Z", "+00:00"))
            pe = datetime.fromisoformat(period_end.replace("Z", "+00:00"))
            total = (pe - ps).total_seconds()
            if total > 0:
                quota_frac = max((_now_utc() - ps).total_seconds() / total, 0.0)
            covered = (_now_utc() - max(ps, mw["start"])).total_seconds()
            cost_frac = min(max(covered / mw["total_seconds"], 0.0), mw["elapsed_frac"])
        except ValueError:
            logger.warning("unparseable Neon consumption period: %s → %s",
                           period_start, period_end)
    projected_gb = transfer_gb / quota_frac if quota_frac >= MIN_PROJECTION_FRAC else None

    # Month-end $ is projected on USAGE and then priced, never by scaling the
    # dollars: the egress line is a hinge (free below 500 GB/project, $0.10/GB
    # above), so doubling a $10 overage gives $20 where the real month-end
    # charge is $70. Compute/storage/branches are linear, so this is exact for
    # them and correct for transfer.
    projected_month_end_usd = None
    if cost_frac >= MIN_PROJECTION_FRAC:
        scale = 1.0 + (1.0 - mw["elapsed_frac"]) / cost_frac
        projected_month_end_usd = round(sum(
            price_neon_project({k: v * scale for k, v in bundle.items()})["total_cost_usd"]
            for bundle in priced_bundles), 4)

    fixed_override = _fixed_usd(budgets, "neon")
    row.update(
        source=pricing_source,
        mtd_cost_usd=totals["total_cost_usd"],
        projected_month_end_usd=projected_month_end_usd,
        quota={"unit": "GB data transfer", "used": round(transfer_gb, 3),
               "limit": quota_gb,
               "projected": round(projected_gb, 3) if projected_gb is not None else None},
        detail={"projects": [p["name"] for p in projects],
                "by_project": per_project,
                **totals,
                "consumption_period": f"{period_start} → {period_end}",
                "pricing_source": pricing_source,
                "consumption_v2_error": v2_error,
                "fixed_monthly_usd_ignored": fixed_override,
                # Always present, even when an operator note wins the `note`
                # field: a stale operator note describing the OLD estimate
                # must not be the only pricing explanation on the page.
                "pricing_note": _NEON_PRICING_NOTE[pricing_source]},
        note=_cfg_note(budgets, "neon") or _NEON_PRICING_NOTE[pricing_source],
    )
    _finish_usd_row(row, mw, _budget_usd(budgets, "neon"), observed_frac=cost_frac)
    # Either binding constraint puts the row "over": the $ budget (pace already
    # set by _finish_usd_row) or the transfer quota that gates the free plan.
    if _pace(projected_gb, quota_gb) == "over":
        row["pace"] = "over"
    row["budget_usd"] = _budget_usd(budgets, "neon")
    return row


def collect_github(mw: dict, budgets: dict, secrets: dict, *, account: str,
                   kind: str, target_year: int | None = None,
                   target_month: int | None = None) -> dict:
    """One row per billing account (org + personal are separate meters with
    separate included-minutes quotas — they are deliberately NOT merged).
    Enhanced billing platform only: the legacy ``settings/billing/actions``
    endpoints are 410-Gone/404 for both accounts (verified 2026-07-17), so the
    included-minutes quota comes from the budgets SSoT.

    ``target_year``/``target_month`` default to the live current month; the
    billing-usage endpoint already scopes its whole response server-side by
    these two params, so reconciliation (``reconcile_github``) reuses this
    same adapter unchanged for a closed prior month — just pass that month's
    year/month instead of "now"."""
    key = f"github_{kind}"
    row = _row(key, f"GitHub ({account} {kind})", source="billing_usage_api")
    # Personal-account billing needs its own user-scoped PAT ("Plan: read");
    # the org token cannot see it (404) — fall back so the row self-heals the
    # moment the operator adds the param, no code change needed.
    token = (secrets.get(SSM_GITHUB_USER_PAT) or secrets.get(SSM_GITHUB_TOKEN)
             if kind == "user" else secrets.get(SSM_GITHUB_TOKEN))
    if not token:
        row.update(status="not_configured", error=f"SSM {SSM_GITHUB_TOKEN} missing")
        return row
    headers = {"Authorization": f"Bearer {token}",
               "Accept": "application/vnd.github+json",
               "X-GitHub-Api-Version": "2022-11-28"}
    base = ("https://api.github.com/organizations/" if kind == "org"
            else "https://api.github.com/users/")
    now = _now_utc()
    year = target_year if target_year is not None else now.year
    month = target_month if target_month is not None else now.month
    try:
        doc = _http_json(f"{base}{account}/settings/billing/usage"
                         f"?year={year}&month={month}", headers)
    except RuntimeError as exc:
        if kind == "user" and SSM_GITHUB_USER_PAT not in secrets \
                and ("HTTP 404" in str(exc) or "HTTP 403" in str(exc)):
            # Known credential gap, not an outage: no fleet token can read the
            # personal account's billing. Surface as not_configured (kept out
            # of the incomplete-totals error banner) with the fix inline.
            row.update(status="not_configured",
                       error=f"needs a cipher813 fine-grained PAT with Plan:read "
                             f"stored at SSM {SSM_GITHUB_USER_PAT}")
            return row
        raise
    # The included-minutes quota (2000/mo, free org) is drawn ONLY by
    # private-repo minutes; public-repo usage appears in usageItems too but is
    # 100%-discounted free (verified live 2026-07-17: 34.9k total minutes, of
    # which most were public-repo/free) — so quota pacing must filter to
    # private repos or it overstates ~17x.
    private_repos = _private_repo_names(account, kind, headers)
    minutes_private, minutes_total, billed, by_product = 0.0, 0.0, 0.0, {}
    # Per-repo minutes + visibility, surfaced on the console so a repo drawing
    # real Actions minutes but classified "private" (or vice versa) is visible
    # at a glance instead of inferred — a wrong hardcoded public/private repo
    # list (not this live-API-derived set) caused a real incident 2026-07-17:
    # an entire self-hosted-runner migration was built for 6 repos that turned
    # out to be public (free/unlimited GHA already), based on their appearing
    # in a billing pull without checking actual visibility. This breakdown is
    # the console-side guardrail against repeating that mistake.
    by_repo: dict[str, float] = {}
    for item in doc.get("usageItems", []):
        product = str(item.get("product", "")).lower()
        net = float(item.get("netAmount", 0) or 0)
        billed += net
        by_product[product] = round(by_product.get(product, 0.0) + net, 2)
        if product == "actions" and "minute" in str(item.get("unitType", "")).lower():
            qty = float(item.get("quantity", 0) or 0)
            minutes_total += qty
            repo = item.get("repositoryName") or "(unattributed)"
            by_repo[repo] = by_repo.get(repo, 0.0) + qty
            if repo in private_repos:
                minutes_private += qty
    minutes_public = round(minutes_total - minutes_private, 1)
    gha_by_repo = sorted(
        (
            {
                "repo": repo,
                "visibility": "private" if repo in private_repos else "public",
                "minutes": round(minutes, 1),
            }
            for repo, minutes in by_repo.items()
        ),
        key=lambda r: r["minutes"],
        reverse=True,
    )
    included = _included_minutes(budgets, key)
    projected_min = _project(minutes_private, mw["elapsed_frac"])
    row.update(
        mtd_cost_usd=round(billed, 2),
        quota={"unit": "private-repo Actions minutes",
               "used": round(minutes_private, 1), "limit": included,
               "projected": round(projected_min, 0) if projected_min is not None else None},
        detail={"billed_usd_by_product": by_product,
                "total_actions_minutes_incl_public_free": round(minutes_total, 1),
                "gha_private_minutes": round(minutes_private, 1),
                "gha_public_minutes": minutes_public,
                "gha_by_repo": gha_by_repo},
    )
    row = _finish_usd_row(row, mw, _budget_usd(budgets, key))
    # Quota pace (included minutes) is the leading signal; billed-$ pace only
    # overrides when a budget is set and projected $ breaches it.
    if row["pace"] is None:
        row["pace"] = _pace(projected_min, included)
    return row


def _private_repo_names(account: str, kind: str, headers: dict) -> set[str]:
    """Names of the account's PRIVATE repos (the only ones that draw the
    included-minutes quota). Org listing filters server-side via type=private;
    the user path needs the user's own PAT (visibility=private on /user/repos
    only works self-scoped)."""
    url = (f"https://api.github.com/orgs/{account}/repos?type=private&per_page=100"
           if kind == "org"
           else "https://api.github.com/user/repos?visibility=private&affiliation=owner&per_page=100")
    names: set[str] = set()
    for page in range(1, 6):  # 500-repo ceiling, far above fleet size
        batch = _http_json(f"{url}&page={page}", headers)
        names.update(r["name"] for r in batch if isinstance(r, dict) and "name" in r)
        if len(batch) < 100:
            break
    return names


def _cfg_note(budgets: dict, key: str) -> str | None:
    """Operator-authored note for a provider from the budgets SSoT (surfaced on
    the row so a manual explanation — e.g. a temporary plan change — reaches the
    console)."""
    return ((budgets.get("providers") or {}).get(key) or {}).get("note")


def _included_minutes(budgets: dict, key: str) -> float | None:
    v = ((budgets.get("providers") or {}).get(key) or {}).get("included_minutes")
    return float(v) if v is not None else None


def _allocation_active(alloc: object, on: date) -> bool:
    """True while a ``temporary_allocation`` applies: ``on`` is ON OR BEFORE
    its ``expires`` (inclusive, a UTC calendar date), the publisher's rule."""
    if not isinstance(alloc, dict):
        return False
    expires = cast("dict[str, object]", alloc).get("expires")
    return on <= date.fromisoformat(str(expires))


def _resolve_line(line: dict[str, object], on: date) -> float | None:
    """Set one line's ``monthly_budget_usd`` to its effective amount on ``on``
    (the allocation's while active, else the standing amount) and return the
    delta from standing; None when the line carries no allocation."""
    alloc = line.get("temporary_allocation")
    standing_raw = line.get("standing_monthly_budget_usd", line.get("monthly_budget_usd"))
    if not alloc or standing_raw is None:
        return None
    standing = float(cast("float", standing_raw))
    effective = (float(cast("float", cast("dict[str, object]", alloc)["monthly_budget_usd"]))
                 if _allocation_active(alloc, on) else standing)
    line["standing_monthly_budget_usd"] = standing
    line["monthly_budget_usd"] = effective
    return effective - standing


def resolve_budgets(budgets: dict[str, object], on: date) -> dict[str, object]:
    """A copy of the published budgets doc with every ``temporary_allocation``
    applied for ``on`` (the collect run's UTC date).

    The publisher resolves allocations for the day it renders, so a copy that
    stops being republished keeps an expired allocation forever. Resolving here
    from the ``standing_monthly_budget_usd`` and ``temporary_allocation`` the
    body already carries makes the collector right on any date. Same rule as the
    publisher, so resolving a fresh copy is a no-op: a provider row with no
    service lines is its own line; a provider with service lines moves by the
    sum of its lines' deltas from its standing total.
    """
    out = copy.deepcopy(budgets)
    providers = out.get("providers")
    if not isinstance(providers, dict):
        return out
    for prow in cast("dict[str, object]", providers).values():
        if not isinstance(prow, dict):
            continue
        provider = cast("dict[str, object]", prow)
        services = provider.get("services")
        if not isinstance(services, dict) or not services:
            _ = _resolve_line(provider, on)
            continue
        deltas = [d for s in cast("dict[str, object]", services).values() if isinstance(s, dict)
                  if (d := _resolve_line(cast("dict[str, object]", s), on)) is not None]
        total = provider.get("standing_monthly_budget_usd", provider.get("monthly_budget_usd"))
        if deltas and total is not None:
            standing = float(cast("float", total))
            provider["standing_monthly_budget_usd"] = standing
            provider["monthly_budget_usd"] = round(standing + sum(deltas), 2)
    return out


def _budget_usd(budgets: dict, key: str) -> float | None:
    v = ((budgets.get("providers") or {}).get(key) or {}).get("monthly_budget_usd")
    return float(v) if v is not None else None


def _fixed_usd(budgets: dict, key: str) -> float | None:
    v = ((budgets.get("providers") or {}).get(key) or {}).get("fixed_monthly_usd")
    return float(v) if v is not None else None


def fixed_rows(budgets: dict, produced_keys: set[str]) -> list[dict]:
    """Budgets-config-only line items (flat subscriptions with no live API) —
    adding a future subscription is a config edit, not a code change."""
    rows = []
    for key, cfg in (budgets.get("providers") or {}).items():
        if key in produced_keys:
            continue
        fixed = cfg.get("fixed_monthly_usd")
        if fixed is None:
            continue
        rows.append(_row(
            key, cfg.get("label", key), status="fixed", source="budgets_config",
            mtd_cost_usd=float(fixed), projected_month_end_usd=float(fixed),
            budget_usd=float(fixed), pace="fixed",
            note=cfg.get("note") or "flat subscription (from expense_budgets.json)"))
    return rows


# ---------------------------------------------------------------------------
# Month-close reconciliation (alpha-engine-config#2849)
#
# Re-queries each provider's OWN adapter (or, for openrouter/deepseek, the
# already-written month-start baseline docs) for the just-CLOSED prior
# month's finalized actual, then diffs it against what the prior month's own
# ``expenses/monthly/{YYYY-MM}.json`` rollup last recorded — never re-derives
# a provider's arithmetic from scratch (same anchor-to-provider principle the
# AWS forecast fix codified). Neon re-queries its consumption-history v2
# metrics for the closed month directly (the window is arbitrary, so the
# final charge is read, not approximated).
# ---------------------------------------------------------------------------

def _prior_month_window(now: datetime) -> dict:
    """The most recently CLOSED calendar month (UTC) as of ``now`` — same
    shape as ``_month_window`` (period id + start), plus ``end`` (first
    instant of ``now``'s month = the exclusive upper bound of the prior
    month). ``elapsed_frac`` is always 1.0: a closed month has nothing left
    to project."""
    this_month_start = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    prior_end = this_month_start
    prior_start = (prior_end - timedelta(days=1)).replace(day=1)
    days = calendar.monthrange(prior_start.year, prior_start.month)[1]
    return {
        "period": prior_start.strftime("%Y-%m"),
        "start": prior_start,
        "end": prior_end,
        "total_seconds": days * 86400.0,
        "elapsed_frac": 1.0,
    }


def _last_recorded_row(prior_doc: dict | None, key: str) -> dict:
    """The prior month's own rollup row for ``key`` (``mtd_cost_usd`` at
    whatever time the last day-of-month collect run happened = "accrued MTD
    final" per the issue's field name; ``projected_month_end_usd`` = "last
    seen" projection) — read directly, never re-derived."""
    if not prior_doc:
        return {}
    for row in prior_doc.get("providers", []):
        if row.get("key") == key:
            return row
    return {}


def _reconciliation_row(key: str, prior_doc: dict | None, actual_final: float | None,
                        *, status: str = "ok", note: str | None = None) -> dict:
    last = _last_recorded_row(prior_doc, key)
    projected_last_seen = last.get("projected_month_end_usd")
    accrued_mtd_final = last.get("mtd_cost_usd")
    delta_usd = delta_pct = None
    if actual_final is not None and accrued_mtd_final is not None:
        delta_usd = round(actual_final - accrued_mtd_final, 2)
        if accrued_mtd_final:
            delta_pct = round(delta_usd / abs(accrued_mtd_final), 4)
        elif actual_final:
            delta_pct = 1.0  # accrued was 0 but the final actual wasn't — full drift
    return {
        "projected_last_seen": projected_last_seen,
        "accrued_mtd_final": accrued_mtd_final,
        "actual_final": round(actual_final, 2) if actual_final is not None else None,
        "delta_usd": delta_usd,
        "delta_pct": delta_pct,
        "status": status,
        "note": note,
    }


def reconcile_aws(prior_mw: dict, budgets: dict, prior_doc: dict | None, s3: Any=None) -> dict:  # pyright: ignore[reportExplicitAny, reportMissingTypeArgument, reportUnknownParameterType]  # untyped SDK object; bare dicts pre-date the strict gate
    """The closed month's FINAL AWS bill: every line of that billing period in
    the export, which AWS rewrites in place until the bill is final."""
    s3 = boto3.client("s3", region_name=REGION) if s3 is None else s3
    got = read_cur_period(s3, prior_mw["period"], (CUR_COST, CUR_USAGE_START))
    if got is None:
        return _reconciliation_row("aws", prior_doc, None, status="not_available",
                                   note=f"billing export has no period {prior_mw['period']}")
    total = sum(float(r.get(CUR_COST) or 0.0) for r in got["rows"])
    return _reconciliation_row(
        "aws", prior_doc, round(total, 2),
        note=f"billing export, refreshed {got['refreshed_at']:%Y-%m-%d %H:%MZ}")


def reconcile_anthropic(prior_mw: dict, budgets: dict, secrets: dict, s3: Any,  # pyright: ignore[reportExplicitAny, reportMissingTypeArgument, reportUnknownParameterType]  # untyped SDK object; bare dicts pre-date the strict gate
                        prior_doc: dict | None) -> dict:
    days = calendar.monthrange(prior_mw["start"].year, prior_mw["start"].month)[1]
    row = collect_anthropic({**prior_mw, "elapsed_frac": 1.0}, budgets, secrets, s3,
                            end=prior_mw["end"], last_day=days)
    return _reconciliation_row("anthropic_api", prior_doc, row.get("mtd_cost_usd"))


def reconcile_counter_diff(s3: Any, prior_period: str, current_period: str, key: str,  # pyright: ignore[reportExplicitAny, reportUnknownParameterType]  # untyped SDK object
                           counter_key: str, prior_doc: dict | None) -> dict:
    """OpenRouter/DeepSeek: zero new HTTP calls. The current month's own
    month-start baseline (``expenses/baselines/{current_period}.json``,
    written first-writer-wins on the 1st) IS the exact end-of-prior-month
    counter reading; diffed against the prior month's own start baseline it
    gives the prior month's full-month counter delta — the same quantity the
    live adapter computes MTD, just over the now-closed full window. Both
    stored counters (``openrouter_total_usage``, ``deepseek_neg_balance``)
    are already oriented to INCREASE with spend (deepseek's is ``-balance``,
    per ``ensure_baseline``/``collect_deepseek``) — a plain forward diff, no
    extra sign handling needed here."""
    prior_base = _s3_json(s3, f"{BASELINE_PREFIX}{prior_period}.json")
    current_base = _s3_json(s3, f"{BASELINE_PREFIX}{current_period}.json")
    if not prior_base or not current_base:
        return _reconciliation_row(
            key, prior_doc, None, status="not_available",
            note="missing month-start baseline for prior or current period — "
                 "cannot diff a closed-month counter window")
    prior_val = (prior_base.get("counters") or {}).get(counter_key)
    current_val = (current_base.get("counters") or {}).get(counter_key)
    if prior_val is None or current_val is None:
        return _reconciliation_row(
            key, prior_doc, None, status="not_available",
            note=f"counter {counter_key} absent from one of the two baselines")
    actual_final = round(max(current_val - prior_val, 0.0), 4)
    return _reconciliation_row(
        key, prior_doc, actual_final,
        note="counter-diff of two already-written month-start baselines — "
             "exact unless a top-up/consumption landed in the instant between "
             "month rollover and this run")


def reconcile_neon(prior_mw: dict, secrets: dict, prior_doc: dict | None) -> dict:
    """Closed-month true-up from the same invoice-aligned v2 metrics the live
    row uses — the endpoint accepts an arbitrary historical window (history
    from 2024-03-01, monthly granularity up to a year back), so the prior
    month's FINAL charge is a real re-query, not an approximation. Only the
    v1 endpoints are Scale-plan-gated, which is what previously made this row
    ``not_available``."""
    if SSM_NEON not in secrets:
        return _reconciliation_row("neon", prior_doc, None, status="not_configured",
                                   note=f"SSM {SSM_NEON} missing")
    headers = {"Authorization": f"Bearer {secrets[SSM_NEON]}", "Accept": "application/json"}
    listing = _http_json("https://console.neon.tech/api/v2/projects", headers)
    org_ids = []
    for proj in listing.get("projects", []):
        org_id = proj.get("org_id")
        if org_id and org_id not in org_ids:
            org_ids.append(org_id)
    if not org_ids:
        return _reconciliation_row("neon", prior_doc, None, status="not_available",
                                   note="no Neon org id on any project — cannot "
                                        "query consumption history")
    total = 0.0
    for org_id in org_ids:
        metrics = neon_consumption_v2(headers, org_id, prior_mw["start"], prior_mw["end"])
        for bundle in metrics.values():
            total += price_neon_project(bundle)["total_cost_usd"]
    return _reconciliation_row(
        "neon", prior_doc, round(total, 4),
        note="re-queried from Neon's invoice-aligned consumption metrics for "
             "the closed month")


def reconcile_github(prior_mw: dict, budgets: dict, secrets: dict, *, account: str,
                     kind: str, prior_doc: dict | None) -> dict:
    row = collect_github(prior_mw, budgets, secrets, account=account, kind=kind,
                         target_year=prior_mw["start"].year,
                         target_month=prior_mw["start"].month)
    key = f"github_{kind}"
    if row["status"] == "not_configured":
        return _reconciliation_row(key, prior_doc, None, status="not_configured",
                                   note=row.get("error"))
    if row["status"] == "error":
        return _reconciliation_row(key, prior_doc, None, status="error", note=row.get("error"))
    return _reconciliation_row(key, prior_doc, row.get("mtd_cost_usd"))


def run_reconciliation(s3: Any, now: datetime, budgets: dict, secrets: dict) -> dict:  # pyright: ignore[reportExplicitAny, reportMissingTypeArgument, reportUnknownParameterType]  # untyped SDK object; bare dicts pre-date the strict gate
    """Month-close true-up entry point (``event["mode"] == "reconcile"``).
    Writes ``expenses/reconciliation/{prior-period}.json`` and returns a
    summary. Each provider is independently fenced (mirrors the ``fenced``
    closure in ``handler`` — one provider's re-query failing must not blank
    the others' reconciliation rows)."""
    prior_mw = _prior_month_window(now)
    prior_doc = _s3_json(s3, f"{MONTHLY_PREFIX}{prior_mw['period']}.json")
    providers: dict[str, dict] = {}

    def fenced(key: str, fn: Any) -> None:  # pyright: ignore[reportExplicitAny]  # adapter callable, mixed signatures
        try:
            providers[key] = fn()
        except Exception as exc:  # noqa: BLE001 — one provider's re-query outage
            # must not blank the others' reconciliation rows.
            _log_provider_failed(key, exc)
            logger.exception("reconciliation for %s failed", key)
            providers[key] = _reconciliation_row(key, prior_doc, None, status="error",
                                                 note=str(exc)[:300])

    fenced("aws", lambda: reconcile_aws(prior_mw, budgets, prior_doc, s3))
    fenced("anthropic_api",
          lambda: reconcile_anthropic(prior_mw, budgets, secrets, s3, prior_doc))
    fenced("openrouter", lambda: reconcile_counter_diff(
        s3, prior_mw["period"], now.strftime("%Y-%m"), "openrouter",
        "openrouter_total_usage", prior_doc))
    fenced("deepseek", lambda: reconcile_counter_diff(
        s3, prior_mw["period"], now.strftime("%Y-%m"), "deepseek",
        "deepseek_neg_balance", prior_doc))
    fenced("neon", lambda: reconcile_neon(prior_mw, secrets, prior_doc))
    fenced("github_org", lambda: reconcile_github(
        prior_mw, budgets, secrets, account=GITHUB_ORG, kind="org", prior_doc=prior_doc))
    fenced("github_user", lambda: reconcile_github(
        prior_mw, budgets, secrets, account=GITHUB_USER, kind="user", prior_doc=prior_doc))

    flagged = [k for k, r in providers.items()
              if r.get("delta_pct") is not None
              and abs(r["delta_pct"]) > RECONCILIATION_DELTA_PCT_THRESHOLD]
    doc = {
        "schema_version": 1,
        "period": prior_mw["period"],
        "as_of": now.isoformat(),
        "providers": providers,
        "delta_pct_threshold": RECONCILIATION_DELTA_PCT_THRESHOLD,
        "flagged": flagged,
    }
    _put_json(s3, f"{RECONCILIATION_PREFIX}{prior_mw['period']}.json", doc)
    return {"period": prior_mw["period"], "providers": len(providers), "flagged": flagged}


# ---------------------------------------------------------------------------
# Counters (lifetime/balance readings) + baseline
# ---------------------------------------------------------------------------

def read_counters(secrets: dict) -> tuple[dict, dict[str, str]]:
    """Fetch the raw monotonic/balance counters for the diff-based providers.
    Returns (counters, errors) — an unreachable provider lands in ``errors``
    and its row is built as status=error downstream."""
    counters: dict = {}
    errors: dict[str, str] = {}
    if SSM_OPENROUTER in secrets:
        try:
            doc = _http_json("https://openrouter.ai/api/v1/credits",
                             {"Authorization": f"Bearer {secrets[SSM_OPENROUTER]}"})
            d = doc.get("data", {})
            counters["openrouter_total_usage"] = float(d["total_usage"])
            counters["openrouter_credits_remaining"] = (
                float(d.get("total_credits", 0)) - float(d["total_usage"]))
        except Exception as exc:  # noqa: BLE001 — recorded per-row downstream
            logger.exception("openrouter counter fetch failed")
            errors["openrouter"] = str(exc)[:300]
    if SSM_DEEPSEEK in secrets:
        try:
            doc = _http_json("https://api.deepseek.com/user/balance",
                             {"Authorization": f"Bearer {secrets[SSM_DEEPSEEK]}"})
            infos = doc.get("balance_infos") or []
            usd = next((b for b in infos if b.get("currency") == "USD"), infos[0] if infos else None)
            if usd is None:
                raise RuntimeError(f"no balance_infos in response: {doc}")
            counters["deepseek_balance"] = float(usd["total_balance"])
            counters["deepseek_currency"] = usd.get("currency", "USD")
        except Exception as exc:  # noqa: BLE001 — recorded per-row downstream
            logger.exception("deepseek counter fetch failed")
            errors["deepseek"] = str(exc)[:300]
    return counters, errors


def ensure_baseline(s3: Any, period: str, counters: dict) -> dict:  # pyright: ignore[reportExplicitAny, reportMissingTypeArgument, reportUnknownParameterType]  # untyped SDK object; bare dicts pre-date the strict gate
    """First-run-of-month counter baseline (first-writer-wins). If the doc
    exists but lacks a counter we can now read (provider key added mid-month),
    it is backfilled in place — the new counter's MTD then accrues from now."""
    key = f"{BASELINE_PREFIX}{period}.json"
    now_iso = _now_utc().isoformat()
    wanted = {}
    if "openrouter_total_usage" in counters:
        wanted["openrouter_total_usage"] = counters["openrouter_total_usage"]
    if "deepseek_balance" in counters:
        wanted["deepseek_neg_balance"] = -counters["deepseek_balance"]
    existing = _s3_json(s3, key)
    if existing is None:
        doc = {"schema_version": 1, "period": period,
               "counters": wanted, "as_of": {k: now_iso for k in wanted}}
        if _put_json(s3, key, doc, if_none_match=True):
            return doc
        existing = _s3_json(s3, key) or doc  # lost the race — read the winner
    missing = {k: v for k, v in wanted.items() if k not in existing.get("counters", {})}
    if missing:
        existing.setdefault("counters", {}).update(missing)
        existing.setdefault("as_of", {}).update({k: now_iso for k in missing})
        _put_json(s3, key, existing)
    return existing


def write_snapshot(s3: Any, counters: dict) -> None:  # pyright: ignore[reportExplicitAny, reportMissingTypeArgument, reportUnknownParameterType]  # untyped SDK object; bare dicts pre-date the strict gate
    """First reading of each UTC day, kept for future trend charts. Best-effort:
    losing the first-writer race (412) is the designed outcome."""
    date_str = _now_utc().strftime("%Y-%m-%d")
    _put_json(s3, f"{SNAPSHOT_PREFIX}{date_str}.json",
              {"schema_version": 1, "as_of": _now_utc().isoformat(), "counters": counters},
              if_none_match=True)


# ---------------------------------------------------------------------------
# Handler
# ---------------------------------------------------------------------------

def _dispatch_spend_monitor() -> dict:
    """Fire `repository_dispatch` so aws-spend-monitor.yml runs on a trigger
    GitHub does not drop (alpha-engine-config-I11374).

    BEST-EFFORT AND NON-FATAL, deliberately. By the time this runs the primary
    deliverable — the expense rollup in S3 — has already landed, and this
    Lambda is itself a named exception to the automation pause because it is
    "the only guard against the credit exhaustion that took every autonomous
    lane dark for three days". Raising here would fail a run whose real work
    succeeded, and take that guard down to fix a secondary notification path.

    It is NOT silent: every outcome is logged and returned in the handler's
    result dict, so a dispatch that stops working shows up in the Lambda's own
    output rather than being swallowed (fail-loud's recording-surface clause —
    the swallowed failure mode is "GitHub unreachable / PAT rejected", the
    primary deliverable survives because it already completed, and the
    recording surface is this return value plus the WARNING log line).
    """
    if not SPEND_MONITOR_DISPATCH_ENABLED:
        logger.info("spend-monitor dispatch disabled by env")
        return {"dispatched": False, "reason": "disabled"}
    try:
        ssm = boto3.client("ssm", region_name=REGION)
        pat = ssm.get_parameter(
            Name=GITHUB_PAT_SSM_PARAM, WithDecryption=True)["Parameter"]["Value"]
        payload = {
            "event_type": SPEND_MONITOR_DISPATCH_EVENT_TYPE,
            "client_payload": {"source": "alpha-engine-expense-collector"},
        }
        req = urllib.request.Request(
            f"https://api.github.com/repos/{SPEND_MONITOR_DISPATCH_REPO}/dispatches",
            data=json.dumps(payload).encode("utf-8"),
            method="POST",
            headers={
                "Authorization": f"Bearer {pat}",
                "Accept": "application/vnd.github+json",
                "Content-Type": "application/json",
                "User-Agent": "expense-collector",
            },
        )
        with urllib.request.urlopen(req, timeout=_DISPATCH_TIMEOUT_SEC) as resp:
            status_code = resp.status
        logger.info(
            "spend-monitor repository_dispatch sent to %s (type=%s, http=%s)",
            SPEND_MONITOR_DISPATCH_REPO, SPEND_MONITOR_DISPATCH_EVENT_TYPE,
            status_code,
        )
        return {"dispatched": True, "status_code": status_code,
                "event_type": SPEND_MONITOR_DISPATCH_EVENT_TYPE}
    except Exception as exc:  # noqa: BLE001 — secondary path, recorded not raised
        logger.warning(
            "spend-monitor repository_dispatch FAILED (non-fatal, the rollup "
            "already landed): %s: %s", type(exc).__name__, exc)
        return {"dispatched": False, "error": f"{type(exc).__name__}: {exc}"}


def handler(event: dict, context: Any) -> dict:  # noqa: ARG001 — Lambda contract  # pyright: ignore[reportExplicitAny, reportMissingTypeArgument, reportUnknownParameterType]  # Lambda context object
    """Dispatches on ``event.get("mode")`` — one Lambda, two EventBridge
    Scheduler rules with different ``Input`` (this codebase's established
    scheduling pattern; see ``deploy.sh``'s ``SCHED_NAMES``/``SCHED_CRONS``/
    ``SCHED_INPUTS``, not a new mechanism):
      - ``"collect"`` (default, incl. ``{}``/missing — preserves the existing
        twice-daily invocation's ``Input: "{}"`` unchanged) — the live MTD
        rollup.
      - ``"reconcile"`` — month-close true-up (alpha-engine-config#2849),
        scheduled ~03:00 UTC on the 2nd of each month."""
    mode = (event or {}).get("mode", "collect")
    if mode == "reconcile":
        return _reconcile(event, context)
    if mode != "collect":
        raise ValueError(f"unknown expense-collector event mode: {mode!r}")
    return _collect(event, context)


def _reconcile(event: dict, context: Any) -> dict:  # noqa: ARG001 — Lambda contract  # pyright: ignore[reportExplicitAny, reportMissingTypeArgument, reportUnknownParameterType]  # Lambda context object
    now = _now_utc()
    s3 = boto3.client("s3", region_name=REGION)
    budgets = _s3_json(s3, BUDGETS_KEY) or {}
    secrets = _load_ssm(SSM_PARAMS)
    return run_reconciliation(s3, now, budgets, secrets)


def _collect(event: dict, context: Any) -> dict:  # noqa: ARG001 — Lambda contract  # pyright: ignore[reportExplicitAny, reportMissingTypeArgument, reportUnknownParameterType]  # Lambda context object
    now = _now_utc()
    mw = _month_window(now)
    s3 = boto3.client("s3", region_name=REGION)
    warnings: list[str] = []

    budgets = _s3_json(s3, BUDGETS_KEY)
    if budgets is not None:
        budgets = resolve_budgets(cast("dict[str, object]", budgets), now.date())
    if budgets is None:
        # Budgets SSoT missing ⇒ every budget/quota field degrades to null.
        # Recorded here + rendered as a page-level warning by the console.
        warnings.append(f"budgets SSoT s3://{BUCKET}/{BUDGETS_KEY} missing — "
                        "no budget/pace fields; seed it from expense_budgets.seed.json")
        budgets = {}

    secrets = _load_ssm(SSM_PARAMS)
    counters, counter_errors = read_counters(secrets)
    baseline = ensure_baseline(s3, mw["period"], counters)
    write_snapshot(s3, counters)

    rows: list[dict] = []

    def fenced(key: str, label: str, fn: Any) -> None:  # pyright: ignore[reportExplicitAny]  # adapter callable, mixed signatures
        # Adapter fence — one provider outage must not blank the others; the
        # failure's recording surface is this row's error field (+ CW logs).
        try:
            rows.append(fn())
        except Exception as exc:  # noqa: BLE001 — see fence rationale above
            _log_provider_failed(key, exc)
            logger.exception("provider %s failed", key)
            rows.append(_row(key, label, status="error", error=str(exc)[:300]))

    fenced("aws", "AWS", lambda: collect_aws(mw, budgets, s3))
    fenced("anthropic_api", "Anthropic API",
           lambda: collect_anthropic(mw, budgets, secrets, s3))
    if "openrouter" in counter_errors:
        rows.append(_row("openrouter", "OpenRouter", status="error",
                         error=counter_errors["openrouter"]))
    else:
        fenced("openrouter", "OpenRouter",
               lambda: collect_openrouter(mw, budgets, secrets, counters, baseline))
    if "deepseek" in counter_errors:
        rows.append(_row("deepseek", "DeepSeek", status="error",
                         error=counter_errors["deepseek"]))
    else:
        fenced("deepseek", "DeepSeek",
               lambda: collect_deepseek(mw, budgets, secrets, counters, baseline))
    fenced("neon", "Neon Postgres", lambda: collect_neon(mw, budgets, secrets))
    fenced("github_org", f"GitHub ({GITHUB_ORG} org)",
           lambda: collect_github(mw, budgets, secrets, account=GITHUB_ORG, kind="org"))
    fenced("github_user", f"GitHub ({GITHUB_USER})",
           lambda: collect_github(mw, budgets, secrets, account=GITHUB_USER, kind="user"))

    rows.extend(fixed_rows(budgets, {r["key"] for r in rows}))

    ok_rows = [r for r in rows if r["status"] in {"ok", "fixed"}]
    err_rows = [r for r in rows if r["status"] == "error"]
    totals = {
        "mtd_usd": round(sum(r["mtd_cost_usd"] or 0 for r in ok_rows), 2),
        "projected_usd": round(sum((r["projected_month_end_usd"]
                                    if r["projected_month_end_usd"] is not None
                                    else (r["mtd_cost_usd"] or 0)) for r in ok_rows), 2),
        "budget_usd": round(sum(r["budget_usd"] for r in ok_rows
                                if r["budget_usd"] is not None), 2),
        "incomplete": bool(err_rows),
    }
    doc = {
        "schema_version": 1,
        "period": mw["period"],
        "as_of": now.isoformat(),
        "month_start": mw["start"].isoformat(),
        "month_elapsed_frac": round(mw["elapsed_frac"], 4),
        "providers": rows,
        "totals": totals,
        "warnings": warnings,
    }
    _put_json(s3, f"{MONTHLY_PREFIX}{mw['period']}.json", doc)
    _put_json(s3, LATEST_KEY, doc)

    # Over-budget Telegram alert (config#2843) — after the rollup write, since
    # it reads the rows' already-computed `pace` field; never allowed to raise
    # (notification-only enhancement layered on top of an already-successful
    # rollup).
    pacing_days = _month_elapsed_days(cast("dict[str, float]", mw))
    alert_result = run_over_budget_alerts(s3, mw["period"], rows, pacing_days)
    # config-I6613 — the depletion pass runs alongside, not instead. Over
    # budget and out of money are different questions, and the fleet was taken
    # down by the second one while the first was green.
    balance_alert_result = run_balance_depletion_alerts(s3, mw["period"], rows)

    # alpha-engine-config-I11113 — soft degradation only: both scanning and
    # notification are best-effort and cannot fail the expense rollup. A scan
    # error is warned, never misreported as zero degraded rows.
    cost_source_alert = run_cost_source_degradation_alert(s3, now)

    if err_rows and not ok_rows:
        # Every live adapter failed — systemic (network/creds/deploy) breakage,
        # not a provider blip: raise so the Lambda error metric pages.
        raise RuntimeError(f"all provider adapters failed: "
                           f"{[(r['key'], r['error']) for r in err_rows]}")
    # alpha-engine-config-I11374 — LAST, after every write and alert, so a
    # GitHub outage can never cost the rollup or the over-budget page.
    spend_monitor_dispatch = _dispatch_spend_monitor()

    return {"period": mw["period"], "providers": len(rows),  # pyright: ignore[reportUnknownVariableType]
            "errors": [(r["key"], r["error"]) for r in err_rows],
            "totals": totals, "alerts": alert_result,
            "balance_alerts": balance_alert_result,
            "cost_source_alert": cost_source_alert,
            "spend_monitor_dispatch": spend_monitor_dispatch}
