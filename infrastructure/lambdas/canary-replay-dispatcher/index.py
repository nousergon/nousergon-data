"""alpha-engine-canary-replay-dispatcher — launch the Saturday-replay canary
(alpha-engine-config#2246) on a dedicated EC2 spot box.

WHY: the Friday dry-preflight is structurally blind to every bug class that
fails Saturday's live run — `--preflight-only`/`--dry-run` never execute
`rag.pipelines.filing_change_detection` (data) or the real held-thesis-
update / qual-analyst / structured-output-retry paths (research) against
live data. This canary actually replays those 3 paths, on a schedule AND
per-PR, so a regression is caught before Saturday instead of during it.

TWO CALLERS, ONE DISPATCH PATH:
  1. EventBridge (Thursday cron) invokes this Lambda directly with
     `{"mode": "scheduled"}` — `research_ref`/`data_ref` default to `main`.
  2. A thin GHA shim on `crucible-research`/`nousergon-data` (gated by the
     `canary:replay` label) invokes this Lambda SYNCHRONOUSLY with
     `{"mode": "pr", "research_ref": ..., "data_ref": ..., "pr_number": ...}`
     — whichever repo's PR triggered the run supplies its own branch ref;
     the OTHER repo defaults to `main`. Brian's binding ruling on #2246: the
     canary ALWAYS runs all 3 probes together regardless of which repo
     changed — a per-repo PR still exercises the full weekly-critical path.

Mechanism (the fleet's async spot-dispatch shape via the shared `nousergon_lib.spot_dispatch` primitives — every
dispatcher in this fleet is deliberately ASYNC: none bets a gating operation
on Lambda's 900s hard ceiling under spot-capacity/LLM-latency variance):
  1. `spot_dispatch.launch_with_fallback()` — spot first, on-demand fallback
     on capacity exhaustion across all pools.
  2. Wait for the instance to run + its SSM agent to come Online.
  3. Fire an async, detached `ssm send-command` (AWS-RunShellScript) that
     runs the krepis.spot_bootstrap render of `_bootstrap_spec`: a clone of
     this public repo (no credential), then `canary_probes.sh` (beside this
     file) as the run user with the resolved refs/run-token/mode. The box
     self-terminates (InstanceInitiatedShutdownBehavior=terminate + the
     rendered watchdog, hard timeout and dead-man — config#1472 shape).

DETERMINISTIC run_token (not a random uuid4): the SCHEDULED path derives `sched-{isoyear}w{isoweek:02d}`
from the current UTC date, and the PR path derives
`pr-{repo-with-slash-flattened}-{pr_number}-{sha[:12]}` from the event
(plus `-a{run_attempt}` when the caller's GHA run attempt is > 1, so a
re-run launches its own box instead of re-reading attempt 1's marker) —
both WITHOUT any IPC. This lets `canary-replay-liveness-probe` (the
Thursday-path watchdog) independently compute the SAME S3 completion-marker
key it needs to poll, with no coupling to this Lambda beyond the shared
derivation function. It also gives natural at-most-one-live-marker
idempotency: a retried Thursday dispatch in the same ISO week, or a
re-pushed commit on the same PR/sha, overwrites the same key rather than
littering orphan markers.

STALE-MARKER GUARD (config-I2753, 2026-07-17): the same "overwrites the
same key" property above has a sharp edge — "overwrites" is only true once
the NEW box finishes and writes its own marker, which is minutes after
this Lambda returns. In between, a poller's first check can still find the
OLD marker from a prior attempt against the same token. `_launch_canary_
replay_spot()` therefore synchronously deletes any pre-existing marker at
`marker_key` (`_clear_stale_marker()`) before launching, so a poller can
never observe a leftover verdict from a previous dispatch; the launched
verdict also carries `dispatched_at` for a caller that wants an extra,
independent freshness check on top.

SYNCHRONOUS CONTRACT: every anticipated
failure mode — concurrency skip, spot+on-demand launch exhaustion, a
malformed event, a stale-marker clear failure, a post-launch SSM
failure — returns a clean, well-formed
`{"launched": false, "reason": ...}` rather than raising, so the per-PR
GHA job's synchronous `aws lambda invoke` gets an unambiguous JSON verdict
to branch on. Only a genuinely unexpected internal bug propagates as an
exception (which EventBridge's Thursday caller then retries, the correct
behavior for a scheduled invocation).

IAM PROFILE — deliberately NOT the shared trading-executor or dashboard
profile. Uses `alpha-engine-canary-replay-executor-profile`, because the per-PR trigger path means this
box is reachable from PR content a contributor (not just a scheduled
trigger) can influence — blast-radius isolation matters more here than for
scheduled-only lanes.

Managed OUTSIDE CloudFormation (same as every sibling dispatcher):
operator-deployed via `deploy.sh --bootstrap`. Merging the PR has ZERO live
effect until the new code + IAM are deployed AND the GHA workflows/
EventBridge rule are wired.
"""

from __future__ import annotations

import json
import logging
import os
import re
import time
from datetime import datetime, timezone

import boto3
from krepis.spot_bootstrap import (
    PrivilegeDrop,
    RunLog,
    SpotBootstrapSpec,
    SsmSecret,
    render_bootstrap,
)
from nousergon_lib import spot_dispatch
from nousergon_lib.spot_dispatch import (
    SpotLaunchError,
    SpotProbeError,
)

logger = logging.getLogger()
logger.setLevel(os.environ.get("LOG_LEVEL", "INFO"))

REGION = os.environ.get("AWS_REGION", "us-east-1")

# Kill-switch: mirrors every other fleet dispatcher's safety valve. Default ON.
DISPATCH_ENABLED = os.environ.get("CANARY_REPLAY_DISPATCH_ENABLED", "true").lower() == "true"

# ── Spot launch config (env-overridable; IAM LOCKSTEP — see iam-policy.json's
# scoped ec2:RunInstances condition, which enumerates these same values;
# changing a default here WITHOUT updating iam-policy.json breaks RunInstances
# with UnauthorizedOperation at the next dispatch) ───────────────────────────
INSTANCE_TYPES = [
    t.strip()
    for t in os.environ.get(
        "CANARY_REPLAY_INSTANCE_TYPES", "t3.medium,t3a.medium,t2.medium"
    ).split(",")
    if t.strip()
]
SUBNETS = [
    s.strip()
    for s in os.environ.get(
        "CANARY_REPLAY_SUBNETS",
        "subnet-a61ec0fb,subnet-1e58307a,subnet-789d3857,"
        "subnet-c670118d,subnet-7cff7c43,subnet-e07166ec",
    ).split(",")
    if s.strip()
]
AMI_ID = os.environ.get("CANARY_REPLAY_AMI_ID", "ami-0c421724a94bba6d6")  # Amazon Linux 2023 x86_64
KEY_NAME = os.environ.get("CANARY_REPLAY_KEY_NAME", "alpha-engine-key")
SECURITY_GROUP = os.environ.get("CANARY_REPLAY_SECURITY_GROUP", "sg-03cd3c4bd91e610b0")
IAM_PROFILE = os.environ.get(
    "CANARY_REPLAY_IAM_PROFILE", "alpha-engine-canary-replay-executor-profile"
)
VOLUME_SIZE_GB = int(os.environ.get("CANARY_REPLAY_VOLUME_SIZE_GB", "40"))

CANARY_REPLAY_TAG_NAME = "alpha-engine-canary-replay-spot"
CANARY_REPLAY_RUN_TOKEN_TAG_KEY = "canary-replay-run-token"
MARKER_BUCKET = os.environ.get("CANARY_REPLAY_MARKER_BUCKET", "alpha-engine-research")

# The box is provisioned by krepis.spot_bootstrap (see `_bootstrap_spec`): a
# credential-free clone of this public repo at BOOTSTRAP_REF (main: a PR's own
# canary never runs that PR's copy of the box workload, and branches cut before
# the script existed keep working), then PROBES_SCRIPT as RUN_USER.
CANARY_REPLAY_BOOTSTRAP_REPO = os.environ.get(
    "CANARY_REPLAY_BOOTSTRAP_REPO", "nousergon/nousergon-data"
)
CANARY_REPLAY_BOOTSTRAP_REF = os.environ.get("CANARY_REPLAY_BOOTSTRAP_REF", "main")
RUN_USER = "ec2-user"
WORK_ROOT = f"/home/{RUN_USER}"
BOOTSTRAP_CHECKOUT = f"{WORK_ROOT}/canary-bootstrap"
PROBES_SCRIPT = "infrastructure/lambdas/canary-replay-dispatcher/canary_probes.sh"
# The one private read left on the box: crucible-research's prompt_loader
# reads research prompts from a sibling checkout named alpha-engine-config.
# The box clones CANARY_REPLAY_PROMPTS_REPO into that directory with the PAT
# below; repointing the prompt source is an env change, not a code change.
CANARY_REPLAY_PROMPTS_REPO = os.environ.get(
    "CANARY_REPLAY_PROMPTS_REPO", "nousergon/alpha-engine-config"
)
CANARY_REPLAY_PROMPTS_REF = os.environ.get("CANARY_REPLAY_PROMPTS_REF", "main")
PROMPTS_CHECKOUT = f"{WORK_ROOT}/alpha-engine-config"
MARKER_SENTINEL = f"{WORK_ROOT}/.canary-marker-written"
CANARY_REPLAY_GH_PAT_SSM = os.environ.get(
    "CANARY_REPLAY_GH_PAT_SSM", "/alpha-engine/saturday_sf_watch/github_pat"
)
RAG_DATABASE_URL_SSM = os.environ.get(
    "CANARY_REPLAY_RAG_DATABASE_URL_SSM", "/alpha-engine/RAG_DATABASE_URL"
)
ROUTER_CONSUMER_SSM = os.environ.get(
    "CANARY_REPLAY_ROUTER_CONSUMER_SSM", "/alpha-engine/ROUTER_CONSUMER_RESEARCH"
)
# Router addressing for the research probes. An undeclared context resolves
# to a loopback router that is not on this box.
ROUTER_URL = os.environ.get("CANARY_REPLAY_ROUTER_URL", "https://router.nousergon.ai:8443")
# Nominal probe runtime ~5-10 min; generous headroom without the fleet's
# usual 2h dispatcher-level ceiling — this box's own work is small and
# bounded. It is both the SSM executionTimeout and the box's hard cap.
MAX_RUNTIME_SECONDS = int(os.environ.get("CANARY_REPLAY_MAX_RUNTIME_SECONDS", "2400"))
# Dead-man failsafe, armed before anything can fail; above the hard cap.
DEADMAN_SECONDS = int(os.environ.get("CANARY_REPLAY_DEADMAN_SECONDS", "25200"))
SHUTDOWN_DELAY_SECONDS = 60
SSM_ONLINE_BUDGET_SEC = int(os.environ.get("CANARY_REPLAY_SSM_ONLINE_BUDGET_SEC", "180"))
CW_LOG_GROUP = os.environ.get("CANARY_REPLAY_CW_LOG_GROUP", "/alpha-engine/canary-replay-spot")

# Defense-in-depth allowlists for event fields embedded verbatim into the SSM
# shell command below. These
# come from a GHA job (not raw external user input), but the same cheap
# regex check rules out shell-metacharacter injection outright.
_REF_RE = re.compile(r"^[A-Za-z0-9_./-]{1,200}$")
_REPO_RE = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")
_SHA_RE = re.compile(r"^[0-9a-f]{7,40}$")
_PR_NUMBER_RE = re.compile(r"^[0-9]+$")
_MODE_RE = re.compile(r"^(scheduled|pr)$")
# GitHub Actions `github.run_attempt`: 1 on the first run, incremented on every
# re-run of the same workflow run. Bounded so it stays a short token suffix.
_RUN_ATTEMPT_RE = re.compile(r"^[1-9][0-9]{0,3}$")


class _InvalidEvent(ValueError):
    """A required event field is missing or fails its allowlist."""


def _require(event: dict, key: str, pattern: "re.Pattern[str]") -> str:
    val = str(event.get(key) or "").strip()
    if not pattern.match(val):
        raise _InvalidEvent(f"missing/malformed {key!r} in event: {val!r}")
    return val


def _optional(event: dict, key: str, pattern: "re.Pattern[str]", default: str) -> str:
    val = str(event.get(key) or "").strip()
    if not val:
        return default
    if not pattern.match(val):
        raise _InvalidEvent(f"malformed {key!r} in event: {val!r}")
    return val


def _scheduled_run_token(now: datetime) -> str:
    """Deterministic per-ISO-week token — see module docstring. A retried
    Thursday dispatch in the same week overwrites the same marker key
    rather than orphaning a new one."""
    iso_year, iso_week, _ = now.isocalendar()
    return f"sched-{iso_year}w{iso_week:02d}"


def _pr_run_token(repo: str, pr_number: str, sha: str, run_attempt: str = "1") -> str:
    """Deterministic per-(repo, PR, sha, run attempt) token — see module
    docstring. A re-pushed commit gets a fresh token (new sha).

    A RE-RUN of the same workflow run on the SAME commit gets a fresh token
    too, via ``run_attempt`` (alpha-engine-config-I11083 / I11579). Keyed on
    sha alone, a re-run collided with the previous attempt's box and marker:
    measured 2026-10-16 on nousergon-data#2183 (run 38880701852, job
    116909685238) — attempt 1's box had written its FAIL marker and was still
    shutting down, so the re-run's dispatch got ``concurrent_skip`` (no
    ``dispatched_at``, freshness floor 0) and the poller re-reported attempt
    1's verdict in 2s without probing anything. A re-run that cannot re-probe
    is not a re-run. Attempt 1 keeps the bare token, so the first dispatch's
    key is unchanged and a caller that sends no ``run_attempt`` is unaffected;
    duplicate deliveries of the SAME attempt still share a token and still
    dedupe."""
    token = f"pr-{repo.replace('/', '-')}-{pr_number}-{sha[:12]}"
    if run_attempt != "1":
        token = f"{token}-a{run_attempt}"
    return token


def _resolve_event_fields(event: dict) -> tuple[str, str, str, str]:
    """Validate the caller's payload; raises _InvalidEvent on any
    missing/malformed field (caught once, at the handler, and converted to a
    clean launched:false — see module docstring's synchronous contract).

    Returns (mode, research_ref, data_ref, run_token).
    """
    mode = _require(event, "mode", _MODE_RE)
    research_ref = _optional(event, "research_ref", _REF_RE, default="main")
    data_ref = _optional(event, "data_ref", _REF_RE, default="main")

    if mode == "scheduled":
        run_token = _scheduled_run_token(datetime.now(timezone.utc))
        return mode, research_ref, data_ref, run_token

    # mode == "pr"
    repo = _require(event, "repo", _REPO_RE)
    pr_number = _require(event, "pr_number", _PR_NUMBER_RE)
    sha = _require(event, "sha", _SHA_RE)
    run_attempt = _optional(event, "run_attempt", _RUN_ATTEMPT_RE, default="1")
    run_token = _pr_run_token(repo, pr_number, sha, run_attempt)
    return mode, research_ref, data_ref, run_token


def _marker_key(run_token: str) -> str:
    return f"tmp/canary/{run_token}.json"


def _fail_marker_command(run_token: str, run_log_uri: str, detail: str) -> str:
    """One shell line that writes a synthetic FAIL marker unless the probes
    already wrote this run's marker (they touch MARKER_SENTINEL after the
    upload; a local file needs no S3 read grant). Without it a poller waits
    out its whole budget for a marker that never comes. Never fails."""
    payload = json.dumps({
        "run_id": run_token,
        "overall_status": "FAIL",
        "probes": [],
        "detail": detail,
        "run_log_s3_uri": run_log_uri,
    })
    target = f"s3://{MARKER_BUCKET}/{_marker_key(run_token)}"
    return (
        f"[ -e {MARKER_SENTINEL} ] || "
        f"{{ printf '%s' '{payload}' | aws s3 cp - {target} "
        f"--content-type application/json --region {REGION} >/dev/null 2>&1 "
        f"&& echo '[canary-replay] wrote synthetic FAIL marker: {detail}'; }} || true"
    )


def _prompts_clone_hook() -> str:
    """Root-side, before the privilege drop: clone the prompts repo with the
    PAT the renderer fetched, then strip the PAT from the checkout and the
    shell before the probes' user can see either."""
    url = f"github.com/{CANARY_REPLAY_PROMPTS_REPO}.git"
    return "\n".join([
        f"rm -rf {PROMPTS_CHECKOUT} {MARKER_SENTINEL}",
        f"git clone -q --depth 1 --branch {CANARY_REPLAY_PROMPTS_REF} "
        f'"https://x-access-token:${{PROMPTS_PAT}}@{url}" {PROMPTS_CHECKOUT}',
        f'git -C {PROMPTS_CHECKOUT} remote set-url origin "https://{url}"',
        "unset PROMPTS_PAT",
        f"chown -R {RUN_USER}:{RUN_USER} {PROMPTS_CHECKOUT}",
    ])


def _bootstrap_spec(research_ref: str, data_ref: str, run_token: str, mode: str,
                    now: datetime) -> SpotBootstrapSpec:
    """The canary box, rendered by krepis.spot_bootstrap (the fleet's spot
    bootstrap): dead-man, SSM watchdog, hard timeout, python3.12, run-log
    shipping, SSM secrets, privilege drop and delayed self-terminate."""
    run_log_uri = (
        f"s3://{MARKER_BUCKET}/overseer/run_logs/canary-replay/"
        f"{now:%Y/%m/%d}/{run_token}.log"
    )
    return SpotBootstrapSpec(
        repo_url=f"https://github.com/{CANARY_REPLAY_BOOTSTRAP_REPO}.git",
        checkout=BOOTSTRAP_CHECKOUT,
        branch=CANARY_REPLAY_BOOTSTRAP_REF,
        region=REGION,
        max_runtime_seconds=MAX_RUNTIME_SECONDS,
        deadman_seconds=DEADMAN_SECONDS,
        unit_prefix="canary-replay",
        run_log=RunLog(local_path=f"/var/log/canary-replay-{run_token}.log", s3_uri=run_log_uri),
        secrets=(
            SsmSecret("PROMPTS_PAT", CANARY_REPLAY_GH_PAT_SSM, required=True),
            SsmSecret("RAG_DATABASE_URL", RAG_DATABASE_URL_SSM, required=True, via_file=True),
            SsmSecret("ROUTER_CONSUMER_RESEARCH", ROUTER_CONSUMER_SSM, required=True,
                      via_file=True),
        ),
        shutdown_delay_seconds=SHUTDOWN_DELAY_SECONDS,
        finish_hook='[ "$rc" -eq 0 ] || ' + _fail_marker_command(
            run_token, run_log_uri, "box exited non-zero before writing a marker"),
        record_before_kill=_fail_marker_command(run_token, run_log_uri, "box killed by a timer"),
        pre_exec_hook=_prompts_clone_hook(),
        privilege_drop=PrivilegeDrop(
            user=RUN_USER,
            command=(
                "bash", f"{BOOTSTRAP_CHECKOUT}/{PROBES_SCRIPT}",
                "--research-ref", research_ref, "--data-ref", data_ref,
                "--run-token", run_token, "--mode", mode,
            ),
            env=(
                ("HOME", WORK_ROOT),
                ("PATH", "/usr/local/bin:/usr/bin:/bin"),
                ("AWS_DEFAULT_REGION", REGION),
                ("KREPIS_EXEC_CONTEXT", "ec2"),
                ("KREPIS_LITELLM_PROXY_URL", ROUTER_URL),
                ("KREPIS_ROUTER_CREDENTIAL_SECRET", "ROUTER_CONSUMER_RESEARCH"),
                ("CANARY_MARKER_BUCKET", MARKER_BUCKET),
                ("CANARY_WORK_ROOT", WORK_ROOT),
                ("CANARY_MARKER_SENTINEL", MARKER_SENTINEL),
                ("CANARY_RUN_LOG_S3_URI", run_log_uri),
            ),
            secret_env_vars=("RAG_DATABASE_URL", "ROUTER_CONSUMER_RESEARCH"),
            chown=(BOOTSTRAP_CHECKOUT,),
            secret_file_prefix="canary-secret-env",
        ),
    )


def _bootstrap_command(research_ref: str, data_ref: str, run_token: str, mode: str) -> str:
    """The async SSM RunShellScript body. Event fields reach it only after
    their allowlists (`_resolve_event_fields`)."""
    return render_bootstrap(
        _bootstrap_spec(research_ref, data_ref, run_token, mode, datetime.now(timezone.utc))
    )


def _launch_instance(run_token: str) -> tuple[str, str]:
    """Launch the canary-replay box; spot first, on-demand fallback on
    capacity exhaustion. Raises SpotLaunchError if both are exhausted —
    caught once by the caller and converted to a clean launched:false.

    The run_token discriminator tag is applied AS PART of the RunInstances
    call (``extra_tags``) rather than as a separate post-launch
    ``create_tags`` call — this closes the TOCTOU race between launch and
    tag write where a second, near-simultaneous dispatch for the same
    run_token could see no tagged instance yet and launch a duplicate box.
    """
    return spot_dispatch.launch_with_fallback(
        INSTANCE_TYPES, SUBNETS,
        image_id=AMI_ID,
        key_name=KEY_NAME,
        security_group_ids=[SECURITY_GROUP],
        iam_instance_profile=IAM_PROFILE,
        volume_size_gb=VOLUME_SIZE_GB,
        tag_name=CANARY_REPLAY_TAG_NAME,
        region=REGION,
        extra_tags={CANARY_REPLAY_RUN_TOKEN_TAG_KEY: run_token},
    )


def _wait_ssm_online(instance_id: str) -> None:
    spot_dispatch.wait_ssm_online(
        instance_id, region=REGION, ssm_online_budget_sec=SSM_ONLINE_BUDGET_SEC
    )


def _send_bootstrap(instance_id: str, research_ref: str, data_ref: str,
                    run_token: str, mode: str) -> str:
    """Fire the async, detached SSM command that runs the canary + self-terminates."""
    return spot_dispatch.send_async_command(
        instance_id,
        _bootstrap_command(research_ref, data_ref, run_token, mode),
        comment=f"canary-replay ({mode}, token {run_token[:24]})",
        region=REGION,
        cw_log_group=CW_LOG_GROUP,
        execution_timeout_seconds=MAX_RUNTIME_SECONDS,
    )


def _running_canary_instance_ids(run_token: str) -> list[str]:
    """Instance ids for a LIVE (pending/running) canary box already working
    THIS exact run_token — prevents a double-dispatch for the same
    ISO-week/PR-sha. Raises SpotProbeError when the probe itself fails; the
    caller degrades to launch-with-dedupe_degraded, never a silent
    fail-open []."""
    return spot_dispatch.running_instance_ids(
        CANARY_REPLAY_TAG_NAME,
        {CANARY_REPLAY_RUN_TOKEN_TAG_KEY: run_token},
        region=REGION,
    )


def _terminate_instance(instance_id: str) -> None:
    spot_dispatch.terminate_on_failure(instance_id, region=REGION, label="canary-replay")


def _clear_stale_marker(run_token: str) -> None:
    """Delete any pre-existing completion marker at this run_token's S3 key
    BEFORE launching a new box (config-I2753 fix).

    run_token is deterministic per (repo, PR, sha) / per ISO-week (module
    docstring's "DETERMINISTIC run_token" section) — a re-dispatch against
    an unchanged commit/week (e.g. a retriggered PR whose head sha hasn't
    moved, or a manual retry within the same ISO week) reuses the EXACT
    SAME marker_key a prior attempt used. Without clearing it first, the
    per-PR GHA poller's very first `head-object` check can find a STALE
    marker left over from a PRIOR (possibly hours/days-old, possibly
    since-fixed-cause) failed attempt and report THAT as this dispatch's
    verdict — while the box just launched hasn't even finished booting.
    Root-caused live 2026-07-17 on crucible-research#444: the GHA "Poll for
    completion marker" step found and reported a marker with
    finished_at ~23h in the past (from the 2026-07-16 Neon-quota-outage
    era) within 2 seconds of dispatch, while the freshly-launched box went
    on to genuinely PASS ~5.5 minutes later — too late, the job had already
    failed the check.

    S3 delete-then-read is strongly read-after-write consistent (no
    eventual-consistency window since Dec 2020), so once this call
    returns, any marker a poller subsequently finds at this key is
    guaranteed to have been written by THIS dispatch, not a leftover. A
    missing key is not an error (idempotent no-op — DeleteObject on an
    absent key is a normal 204, boto3 does not raise). Any OTHER S3
    failure propagates (fail-loud): a silently-kept stale marker produces
    a WRONG verdict, which is worse than a failed dispatch that produces no
    verdict at all — the caller converts this to a clean launched:false
    rather than proceeding into launching a box whose result nobody can
    trust to be freshly reported.
    """
    boto3.client("s3", region_name=REGION).delete_object(
        Bucket=MARKER_BUCKET, Key=_marker_key(run_token)
    )


def _launch_canary_replay_spot(mode: str, research_ref: str, data_ref: str,
                               run_token: str) -> dict[str, object]:
    """Launch + bootstrap the canary box. SYNCHRONOUS contract: every
    anticipated failure mode returns a clean, well-formed launched:false
    rather than raising — see module docstring."""
    if not DISPATCH_ENABLED:
        logger.warning("CANARY_REPLAY_DISPATCH_ENABLED=false — canary spot NOT launched")
        return {"launched": False, "reason": "disabled", "run_token": run_token}

    dedupe_degraded = False
    dedupe_probe_error = ""
    existing: list[str]
    try:
        existing = _running_canary_instance_ids(run_token)
    except SpotProbeError as exc:
        dedupe_degraded = True
        dedupe_probe_error = f"{type(exc).__name__}: {exc}"
        existing = []
        logger.error(
            "canary-replay concurrency probe FAILED for token=%s — proceeding to "
            "launch with dedupe_degraded=true: %s", run_token, dedupe_probe_error,
        )
    if existing:
        logger.warning(
            "canary-replay box already live for token=%s (%s) — skipping launch",
            run_token, existing,
        )
        # marker_key is carried here too: the per-PR poller treats
        # concurrent_skip as "poll the in-flight box's marker", and it can
        # only do that if it is told WHERE. Omitting it made the poller poll
        # the literal key "null" for its whole 20-minute budget (measured
        # 2026-10-01 on nousergon-data#1998, run 36822071260 attempt 2: the
        # attempt-1 box was still shutting down when the re-run dispatched).
        # No dispatched_at: this call launched nothing, so the poller's
        # freshness floor stays 0 and it accepts the live box's own marker.
        return {"launched": False, "reason": "concurrent_skip",
                "existing_instance_ids": existing, "run_token": run_token,
                "marker_key": _marker_key(run_token)}

    try:
        _clear_stale_marker(run_token)
    except Exception as exc:  # noqa: BLE001 — converted to a clean launched:false
        logger.error(
            "canary-replay marker-clear FAILED for token=%s — aborting dispatch "
            "rather than risk a poller reading a stale marker: %s: %s",
            run_token, type(exc).__name__, exc,
        )
        return {"launched": False, "reason": "marker_clear_failed",
                "error": f"{type(exc).__name__}: {exc}", "run_token": run_token,
                "dedupe_degraded": dedupe_degraded}

    dispatched_at = time.time()
    try:
        instance_id, market = _launch_instance(run_token)
    except SpotLaunchError as exc:
        logger.error("canary-replay spot launch failed: %s: %s", type(exc).__name__, exc)
        return {"launched": False, "reason": "launch_failed", "error": str(exc),
                "run_token": run_token}

    logger.info("launched canary-replay box %s (%s) for token=%s%s", instance_id, market,
                run_token, " dedupe_degraded=true" if dedupe_degraded else "")

    try:
        _wait_ssm_online(instance_id)
        command_id = _send_bootstrap(instance_id, research_ref, data_ref, run_token, mode)
    except Exception as exc:  # noqa: BLE001 — converted to a clean launched:false
        _terminate_instance(instance_id)
        logger.error("canary-replay post-launch step failed for %s: %s: %s",
                     instance_id, type(exc).__name__, exc)
        return {"launched": False, "reason": "post_launch_failed",
                "instance_id": instance_id, "error": str(exc),
                "run_token": run_token, "dedupe_degraded": dedupe_degraded}

    logger.info(
        "canary-replay dispatched: instance=%s market=%s command=%s mode=%s "
        "research_ref=%s data_ref=%s run_token=%s dedupe_degraded=%s",
        instance_id, market, command_id, mode, research_ref, data_ref, run_token,
        dedupe_degraded,
    )
    verdict: dict[str, object] = {
        "launched": True,
        "reason": "launched",
        "instance_id": instance_id,
        "market": market,
        "command_id": command_id,
        "mode": mode,
        "research_ref": research_ref,
        "data_ref": data_ref,
        "run_token": run_token,
        "marker_key": _marker_key(run_token),
        # config-I2753 defense-in-depth: the primary fix is
        # _clear_stale_marker() above, but a caller that independently
        # wants to double-check freshness (belt-and-suspenders against any
        # future variant of the same staleness class) can reject any
        # marker whose finished_at predates this dispatch.
        "dispatched_at": dispatched_at,
        "dedupe_degraded": dedupe_degraded,
    }
    if dedupe_degraded:
        verdict["dedupe_probe_error"] = dedupe_probe_error
    return verdict


def handler(event: dict, context: object) -> dict[str, object]:  # noqa: ARG001 — Lambda contract
    """Entrypoint for both callers — see module docstring. `event` carries
    `{"mode": "scheduled"}` (EventBridge Thursday cron) or
    `{"mode": "pr", "repo", "pr_number", "sha", "research_ref"?, "data_ref"?}`
    (GHA per-PR shim, synchronous invoke).

    Returns {"launched": bool, "reason": str, "run_token": str, ...} — the
    per-PR GHA job reads this DIRECTLY as its success signal and then polls
    `marker_key` for the probe verdict. Every anticipated failure (malformed
    event, concurrency skip, spot+on-demand launch exhaustion, post-launch
    SSM failure) is a clean return, never an exception — see module
    docstring's synchronous contract.
    """
    event = event or {}
    try:
        mode, research_ref, data_ref, run_token = _resolve_event_fields(event)
    except _InvalidEvent as exc:
        logger.error("invalid canary-replay event: %s", exc)
        return {"launched": False, "reason": "invalid_event", "error": str(exc)}

    logger.info(
        "canary-replay trigger: mode=%s research_ref=%s data_ref=%s run_token=%s",
        mode, research_ref, data_ref, run_token,
    )
    return _launch_canary_replay_spot(mode, research_ref, data_ref, run_token)
