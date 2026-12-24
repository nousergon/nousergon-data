#!/usr/bin/env bash
# infrastructure/spot_data_weekly.sh — Launch a weekly data workload on its
# own fresh spot EC2 (c5.large-class), run it, emit a heartbeat on success,
# and self-terminate.
#
# ONE SPOT PER WORKLOAD (preflight-task-split, 2026-05-16): the weekly SF
# (ne-weekly-freshness-pipeline) SSM-invokes this script on the launching
# host once per data state, and each invocation launches its OWN spot for
# exactly one workload:
#
#   SF state MorningEnrich → --morning-enrich-only
#       (Saturday-morning polygon T+1 fill: weekly_collector.py --morning-enrich)
#   SF state DataPhase1    → --phase1-only
#       (full price-cache refresh: weekly_collector.py --phase 1)
#   SF state RAGIngestion  → --rag-only
#       (rag/pipelines/run_weekly_ingestion.sh)
#   SF state DataPhase2    → --phase2-only
#       (alt-data refresh: weekly_collector.py --phase 2 — moved off a
#        lambda:invoke by alpha-engine-config-I5759; its ~33-min serial floor
#        does not fit Lambda's 900s maximum at the current universe size)
#
# Each SF state polls its own spot's completion independently (Wait /
# CheckStatus / RetryGate / Reissue loop in step_function.json), so a
# phase1 failure no longer re-pays the ~28-min morning-enrich, and a RAG
# failure doesn't invalidate the price data. The pre-split single-spot
# bundle survives only as MANUAL rerun modes: --data-only (morning-enrich
# + phase1) and the no-flag default "full" (morning-enrich + phase1 + RAG
# on one spot) — the SF never uses them.
#
# Origin: moved off ae-dashboard (t3.micro, 1 GB RAM) after the 2026-04-16
# OOM incident (features/compute.py in the DAILY code path exhausted micro
# memory). Saturday's Phase 1 uses a different code path and hasn't OOM'd
# historically, but running heavy data-refresh workloads on 1 GB RAM is
# fragile-by-design. This spot pattern mirrors the Backtester +
# PredictorTraining launchers so all heavy weekly compute lives on
# fresh, self-terminating instances instead of the always-on micro.
#
# **2026-05-27 — SSH/SCP → SSM transport migration (ROADMAP L342 PR 2).**
# Communication with the spot is now via `aws ssm send-command`
# (IAM-authenticated, CloudTrail-audited) wrapped at the lib chokepoint
# `python -m krepis.ssm_dispatcher run` (invoked directly via krepis per
# config#1649 — the nousergon_lib re-export shim is guard-less under
# `python -m` on lib >=0.81.0 and silently no-ops). No port-22 inbound on
# the spot SG; no ssh / scp / ssh-keyscan. The private config.yaml is
# staged to a temporary S3 prefix the dispatcher controls and pulled
# down by the spot via its existing `alpha-engine-executor-profile` IAM
# role's `s3:GetObject` grant. Mirrors alpha-engine-predictor #168 +
# alpha-engine-lib v0.35.0 `ssm_dispatcher` (PR 1 of the 5-PR arc); this
# is PR 2. Closes the (i) alive-SSH-path finding from the 2026-05-24
# audit.
#
# Usage:
#   ./infrastructure/spot_data_weekly.sh --morning-enrich-only  # one spot: morning enrich (SF: MorningEnrich)
#   ./infrastructure/spot_data_weekly.sh --phase1-only          # one spot: DataPhase1 (SF: DataPhase1)
#   ./infrastructure/spot_data_weekly.sh --rag-only             # one spot: RAG ingestion (SF: RAGIngestion)
#   ./infrastructure/spot_data_weekly.sh --phase2-only          # one spot: alt data (SF: DataPhase2)
#   ./infrastructure/spot_data_weekly.sh --data-only            # manual rerun: morning-enrich + phase1
#   ./infrastructure/spot_data_weekly.sh                        # manual full bundle: enrich + phase1 + rag
#   ./infrastructure/spot_data_weekly.sh --smoke-only      # quick validation, then terminate
#   ./infrastructure/spot_data_weekly.sh --preflight-only  # boot + DataPhase1/MorningEnrich preflight, exit 0 (NO fetch/write)
#   ./infrastructure/spot_data_weekly.sh --rag-only --preflight-only  # boot + RAG-path preflight, exit 0 (NO fetch/write)
#   ./infrastructure/spot_data_weekly.sh --instance-type c5.xlarge   # override size
#   ./infrastructure/spot_data_weekly.sh --branch my-branch          # override branch
#
# --preflight-only (Friday shell-run dry path, ROADMAP "Friday shell-run —
# per-module dry-path activation" owed-item #1): boots the spot for real,
# installs deps, runs the EXISTING preflight (env/secret resolution via
# get_secret, AWS/SSM reachability, ArcticDB connect + libraries-present
# read, S3 HEAD), then exits 0 BEFORE any collector fetch or any
# S3/ArcticDB/config write. Hard invariant: ZERO external API data fetches
# (the preflight's polygon/FRED *reachability probes* are sub-second
# auth/HEAD-class calls that fetch no collector data) and ZERO
# S3/ArcticDB/config/email/SNS mutations under this flag. The point is to
# catch bootstrap-class breakage (lib-pin drift, sys.path collision, stale
# ArcticDB symbol, SSM timeout, Dockerfile/image gap) ~12h before the real
# Saturday run. Composes with --rag-only: `--rag-only --preflight-only`
# runs ONLY the RAG-path preflight (rag.preflight: env-vars + S3 HEAD);
# `--preflight-only` alone runs ONLY the DataPhase1/MorningEnrich preflight.
#
# Prerequisites on the launching host (ae-dashboard when invoked by the
# Saturday Step Function):
#   - AWS CLI with perms to RunInstances / TerminateInstances /
#     DescribeInstances / SendCommand / GetCommandInvocation /
#     ssm:SendCommand on the spot's SSM document
#   - alpha-engine-data checked out at the script's parent dir
#   - /opt/nousergon/bin/lib-python present on the launching host — the
#     ops-owned guard over the box's declared krepis venv, which provides
#     both the `ec2_spot` and `ssm_dispatcher` CLIs (LIB_PYTHON names it)
#
# Secrets resolve from SSM at Python startup via
# nousergon_lib.secrets.get_secret(); the spot's IAM profile
# (alpha-engine-executor-profile) grants ssm:GetParameter on /alpha-engine/*.
# No .env is sourced anywhere in this script post the 2026-05-14 .env-deprecation arc.

set -euo pipefail

# SSM RunCommand does not set HOME; default it for the config-file lookup below.
export HOME="${HOME:-/home/ec2-user}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

# ── Spot configuration ──────────────────────────────────────────────────────
# Values mirror alpha-engine-backtester/infrastructure/spot_backtest.sh so
# new IAM/security-group/subnet resources aren't introduced. If any of these
# change in the backtester launcher, this file should change in lockstep.
AWS_REGION="${AWS_REGION:-us-east-1}"
S3_BUCKET="${S3_BUCKET:-alpha-engine-research}"
BRANCH="${BRANCH:-main}"
# Capacity-resilient instance-type fallback set (2026-05-22 incident:
# Evaluator's launch hit InsufficientInstanceCapacity for c5.large in
# us-east-1f). All 2 vCPU / 4-8 GB RAM — equivalent for our workloads.
# Order = preference; the lib CLI tries each in turn until one launches.
# ORDER IS LOAD-BEARING, current-generation-first (alpha-engine-config-I11412).
# krepis.ec2_spot.launch walks types x subnets IN ORDER, and launch_with_fallback
# buys the FIRST entry on the on-demand rung, so the head of this list is both
# where spot launches concentrate and what an escalation is billed as. August
# 2026: 456.8 on-demand BoxUsage:c5.large hours alongside 489.0 spot hours, a 48%
# escalation rate, because c5.large led. c6a/c7a/c7i were granted by
# nous-ergon-ops-PR1388 (2 vCPU / 4096 MiB / x86_64, verified against
# ec2:DescribeInstanceTypes); they add an AMD gen6 and a two-vendor gen7 rung, so
# the rotation now spans three generations and two silicon vendors instead of
# exhausting four gen5/gen6 pools and escalating. m5.large stays LAST: it is the
# only 8 GiB member and the only non-c family here.
INSTANCE_TYPES="${INSTANCE_TYPES:-c6i.large,c6a.large,c7i.large,c7a.large,c5.large,c5a.large,m5.large}"
# Backward-compat: --instance-type X collapses the list to a single type.
INSTANCE_TYPE=""
AMI_ID="ami-0c421724a94bba6d6"      # Amazon Linux 2023 x86_64
# Spot-side watchdog budget: DataPhase1 historically runs 25-35 min;
# RAG ingestion adds another 20-45 min. 90 min with headroom covers both
# plus pip install + preflight. If the workload legitimately needs longer,
# bump this — don't silently rely on the orphan reaper.
MAX_RUNTIME_SECONDS="${MAX_RUNTIME_SECONDS:-5400}"

# alpha-engine-config-I10194 §3 — DECLARED, not defaulted (full rationale and
# the measured 2026-09-04 evidence live in _spot_common.sh's
# `_STAGE_WINDOW_TRACKS_CYCLE` block). This script's SF-wired mode is
# `--phase2-only` -> `weekly_collector.py --phase 2` -> `_run_phase2`, whose
# `alternative` phase auto-skips when this cycle's output is already on S3;
# the script's other modes reach `_run_phase1` (eight auto-skipping phases)
# as well. So a rerun of DataPhase2 legitimately writes nothing new and its
# own valid output predates this execution. The bare assignment is
# deliberate: `${VAR:-1}` here would be the I6922 swallow.
#
# This is the CLASS, not the instance: I10194 §3 measured the defect on
# DataPhase1, and DataPhase2 shares the auto-skip property that causes it.
# MorningEnrich deliberately does NOT declare this — every phase in
# `_run_morning_enrich` goes through `_maybe_phase`, which pins
# `supports_auto_skip=False`, so for that stage the current
# "this execution's start" semantics remain the correct leftover detector.
_STAGE_WINDOW_TRACKS_CYCLE=1
# Set to 1 only by the --max-runtime-seconds flag: the rag-only 4h-cap
# override below must not clobber an explicit operator value. MUST be
# default-initialized here — this script runs under `set -u`, and the flag
# path is the only assignment (2026-07-18: the missing default killed every
# SF-driven rag-only dispatch with "MAX_RUNTIME_EXPLICIT: unbound variable").
MAX_RUNTIME_EXPLICIT="${MAX_RUNTIME_EXPLICIT:-0}"
# RUN_TOKEN is the SF execution name, exported to this launcher by
# krepis.ssm_log_capture (empty on an ad-hoc run). Declared here, in the
# DISPATCHING shell, because the phase2-only heredoc forwards it on purpose:
# its `export RUN_TOKEN=$(printf '%q' "${RUN_TOKEN:-}")` line expands HERE,
# before SSM ships the body. The shared heredoc detector
# (nousergon_lib.shell_contracts, tests/test_shared_heredoc_expansion.py)
# reads a variable assigned only inside a heredoc as a lost worker-local, so
# this assignment is what marks the expansion as a dispatcher-side injection.
# Behaviour is unchanged: every read of it is `${RUN_TOKEN:-...}` or `-n`, and
# an unset token stays unexported to child processes.
RUN_TOKEN="${RUN_TOKEN:-}"
# ── Spot-interruption resilience (2026-05-30 incident) ──────────────────────
# The Saturday SF DataPhase1 failed when this run's nested spot
# (i-02e498e018441751f, c5.large/us-east-1a) was reclaimed by AWS *mid-
# workload* with spot-request status `instance-terminated-no-capacity`.
# The lib launcher (nousergon_lib.ec2_spot) already rotates
# instance_type × subnet on *acquisition* InsufficientInstanceCapacity,
# but nothing relaunched after a *mid-run* reclamation — the workload
# SSM command returned ResponseCode -1 (lost instance), the orchestrator
# exited 1, and the whole weekly pipeline failed.
#
# on_exit (the EXIT trap below) now classifies the failure: a *confirmed
# spot interruption* (no-capacity / price / capacity-oversubscribed
# reclamation, or all-combinations-exhausted launch) relaunches a fresh
# spot up to MAX_SPOT_ATTEMPTS. A *genuine workload error* (the inner
# script raised — instance still fulfilled) is NOT retried and fails
# loud per the fail-fast posture: blind retry would mask a real bug.
# SPOT_ATTEMPT is threaded across re-execs via the env.
#
# Default 2 (i.e. one relaunch). The binding constraint is the OUTER SSM
# executionTimeout the Saturday SF sets on the orchestrator invocation
# (DataPhase1 / MorningEnrich = 5400s, RAGIngestion = 3600s). A phase1
# relaunch worst-cases at ~65 min (boot ~7 + killed-mid-run, then boot ~7
# + full ~35), which fits 5400s; a SECOND relaunch (~107 min) would blow
# that outer timeout and the orchestrator command would be killed mid-
# attempt. So raising MAX_SPOT_ATTEMPTS REQUIRES raising the matching SF
# executionTimeout in alpha-engine-data/infrastructure/step_function.json
# in lockstep — otherwise the extra attempts are dead budget.
MAX_SPOT_ATTEMPTS="${MAX_SPOT_ATTEMPTS:-2}"
SPOT_ATTEMPT="${SPOT_ATTEMPT:-1}"
# alpha-engine-config#883 — MAX_SPOT_ATTEMPTS ↔ SF executionTimeout coupling
# guard. Passed to the lib chokepoint's --sf-execution-timeout/
# --per-attempt-seconds flags (see _spot_failure_reason below); when set, the
# lib refuses to advise a relaunch the outer SF budget cannot absorb. Empty by
# default (the SF sets a per-STATE executionTimeout, not one this script reads
# directly) — the bound is MAX_SPOT_ATTEMPTS only unless an operator threads
# the actual state's executionTimeout through explicitly.
SF_EXECUTION_TIMEOUT="${SF_EXECUTION_TIMEOUT:-}"
# Backoff before a relaunch so a transient regional capacity dip has a
# moment to clear (the launcher rotates AZ/type anyway, but a brief pause
# materially raises the odds the next attempt lands).
SPOT_RETRY_BACKOFF_SECONDS="${SPOT_RETRY_BACKOFF_SECONDS:-20}"
# Key-pair name kept ONLY for compatibility with
# nousergon_lib.ec2_spot's --key-name flag — the spot still launches
# with this key associated, but NOTHING in this script SSH's into the
# instance. Communication is via SSM; the key remains as a manual
# break-glass option (operator can `ssh -i ~/.ssh/...pem` only if the
# security group's port-22 inbound rule is temporarily re-opened, which
# it should NOT be in steady state — see ROADMAP L342 PR 5).
KEY_NAME="alpha-engine-key"
SECURITY_GROUP="sg-03cd3c4bd91e610b0"
# All 6 default-VPC subnets across us-east-1{a,b,c,d,e,f}. The lib CLI
# (nousergon_lib.ec2_spot) rotates across this list on capacity
# error. Verified 2026-05-22 — all 6 are public-IP-on-launch, all in
# vpc-566f002e, all with ~4091 free IPs. If the VPC topology changes,
# update via `aws ec2 describe-subnets --filters Name=vpc-id,Values=vpc-566f002e`.
SUBNETS="${SUBNETS:-subnet-a61ec0fb,subnet-1e58307a,subnet-789d3857,subnet-c670118d,subnet-7cff7c43,subnet-e07166ec}"
IAM_PROFILE="alpha-engine-executor-profile"
# Lib CLI path. The ops-owned guard /opt/nousergon/bin/lib-python
# (nous-ergon-ops: alpha-engine-dashboard/live/infrastructure/bin/lib-python)
# execs the box's DECLARED krepis venv and aborts with EX_CONFIG (78), naming
# the version it found, rather than silently falling back to a co-tenant
# checkout — the defect alpha-engine-config-I6931/I7343 removes.
#
# It is NOT the default here, because THIS SCRIPT DOES NOT RUN ON THAT BOX
# (alpha-engine-config-I7386). The guard is installed by
# nous-ergon-ops/alpha-engine-dashboard/live/infrastructure/bin/install-box-config.sh,
# whose whole tree provisions the DASHBOARD BOX. This file is sourced by
# spot_morning_enrich.sh / spot_data_phase1.sh / spot_rag_ingestion.sh, which
# the weekly SF delivers as ssm:sendCommand payloads to $.ec2_instance_id —
# the ephemeral weekly-freshness spot. That spot is bootstrapped by
# infrastructure/lambdas/weekly-freshness-spot-dispatcher/index.py
# (_bootstrap_command): it clones four repos and builds
# /home/ec2-user/alpha-engine-dashboard/.venv, and never creates
# /opt/nousergon. Measured on execution
# friday-shell-2026-08-14-validate-i7382, MorningEnrich:
# "_spot_common.sh: line 128: /opt/nousergon/bin/lib-python: No such file or
# directory", exit 127.
#
# So the default names the interpreter that host actually has. The
# ${LIB_PYTHON:-...} override is preserved, so a caller ON a box that does
# have the guard still names it explicitly and gets the declared floor.
# Do NOT add a guard block here: the contract lives ONCE, in the repo that
# owns the box's provisioning (nine copies across five repos is I6922). The
# SOTA close — install the guard on the spot too, then restore this default —
# is alpha-engine-config-I7383.
LIB_PYTHON="${LIB_PYTHON:-/home/ec2-user/alpha-engine-dashboard/.venv/bin/python}"

# Stage-coverage window (alpha-engine-config-I7214): the instant this launcher
# started. An artifact whose LastModified predates it is a leftover from a
# previous cycle, not this run's output — an existence-only probe cannot tell
# those apart, which is how a stage that STOPPED writing keeps reading green.
# Restated here rather than sourced: this script does NOT source
# _spot_common.sh (it carries its own run_ssm/launch pair, see the header).
_STAGE_WINDOW_START="${_STAGE_WINDOW_START:-$(date -u +%Y-%m-%dT%H:%M:%SZ)}"
# Exported so the relaunch re-exec inherits the execution's start — see the
# same line in _spot_common.sh (rehearsal-2026-09-25-1 DataPhase1).
export _STAGE_WINDOW_START

# The window rule lives in ONE file, sourced by both this file and the
# spot_data_weekly.sh monolith (alpha-engine-config-I10194 §3).
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/_stage_window.sh"

# What the attempt after a spot interruption does differently (demote the
# reclaimed pool; final attempt on-demand) — the same ONE file _spot_common.sh
# sources (alpha-engine-config-I11565).
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/_spot_relaunch.sh"

# ── Parse flags ──────────────────────────────────────────────────────────────
# RUN_MODE values:
#   full                — phase1 + rag (legacy bundled, manual/adhoc)
#   smoke-only          — imports + --phase 1 --dry-run, then terminate
#   rag-smoke-only      — RAG-via-SSM dry-run, then terminate
#   rag-only            — only RAG ingestion (DataPhase1 ran earlier)
#   data-only           — morning-enrich + phase1 + prune (legacy bundled,
#                          manual/adhoc backward-compat — RAG separate)
#   morning-enrich-only — ONLY weekly_collector.py --morning-enrich, then
#                          terminate (Saturday SF MorningEnrich state)
#   phase1-only         — ONLY weekly_collector.py --phase 1 + prune, then
#                          terminate (Saturday SF DataPhase1 state)
#   launch-only         — launch + bootstrap + deps, write the instance-id
#                          artifact to --id-artifact-key, then EXIT LEAVING
#                          THE SPOT RUNNING (weekday LaunchDailyDataSpot
#                          state, config#1807: the pre-open data phase runs
#                          on this spot instead of the trading box; the SF
#                          SSM-dispatches each data state to the spot
#                          directly and terminates it afterwards; the
#                          on-box systemd watchdog is the orphan backstop)
#
# The preflight-task-split (2026-05-16, plan
# alpha-engine-docs/private/preflight-task-split-260516.md) introduced
# morning-enrich-only / phase1-only so the Saturday SF runs each
# preflight-bearing action as its own SF task: a phase1 failure no longer
# re-pays the ~28-min morning-enrich. data-only stays for manual reruns.
RUN_MODE="full"
# PREFLIGHT_ONLY is a MODIFIER, orthogonal to RUN_MODE — it composes with
# the data path (default / --data-only / --phase1-only / --morning-enrich-only)
# AND with --rag-only. When set, every workload invocation is replaced by
# its existing preflight + an early `exit 0`; no collector fetch or
# S3/ArcticDB/config write code path is reachable. The preflight-task-split
# (2026-05-16) modes still select WHICH preflight (phase1 vs morning_enrich
# vs RAG) runs; --preflight-only only swaps "preflight + work" for
# "preflight + exit 0".
PREFLIGHT_ONLY=0
# Preserve the verbatim CLI args so the spot-interruption retry can
# self-re-exec this script with an identical mode/flag set on a fresh
# spot (see the on_exit retry trap below). Captured BEFORE the parse
# loop's `shift`s consume them.
ORIG_ARGS=("$@")
while [[ $# -gt 0 ]]; do
    case "$1" in
        --smoke-only) RUN_MODE="smoke-only"; shift ;;
        --rag-smoke-only) RUN_MODE="rag-smoke-only"; shift ;;
        --rag-only) RUN_MODE="rag-only"; shift ;;
        --data-only) RUN_MODE="data-only"; shift ;;
        --morning-enrich-only) RUN_MODE="morning-enrich-only"; shift ;;
        --phase1-only) RUN_MODE="phase1-only"; shift ;;
        --phase2-only) RUN_MODE="phase2-only"; shift ;;
        --launch-only) RUN_MODE="launch-only"; shift ;;
        --id-artifact-key) ID_ARTIFACT_KEY="$2"; shift 2 ;;
        --max-runtime-seconds) MAX_RUNTIME_SECONDS="$2"; MAX_RUNTIME_EXPLICIT=1; shift 2 ;;
        --preflight-only) PREFLIGHT_ONLY=1; shift ;;
        --instance-type) INSTANCE_TYPE="$2"; shift 2 ;;  # legacy: collapses INSTANCE_TYPES to single value
        --branch) BRANCH="$2"; shift 2 ;;
        *) echo "Unknown flag: $1"; exit 1 ;;
    esac
done

# ── config#2938: rag-only full-universe news-sweep budget ────────────────────
# RAGIngestion's Step 5/9 is the multi-source news sweep whose Polygon leg
# (5 req/min, account-wide) now covers the FULL ~944-ticker universe (~3.15h)
# per config#2938 ruling 1. The DataPhase1-sized defaults (5400s watchdog,
# 3600s inner workload) SIGKILLed it twice on 2026-07-18. rag-only therefore
# gets the config#2938 hard cap (6h since 2026-07-18 — measured filings phase
# >=1h precedes the ~3.15h Polygon sweep) on BOTH the spot-side watchdog and the inner
# workload SSM call. These MUST stay in lockstep with the RAGIngestion
# executionTimeout in step_function.json (14400s) and the
# WEEKLY_RAG_EXECUTION_TIMEOUT_SECONDS constant in
# collectors/news_sources/fetch_budget.py — guarded by
# tests/test_rag_ingestion_news_budget_wiring.py. Other modes (DataPhase1,
# workloads) keep the 5400s default; an explicit --max-runtime-seconds still
# wins so an operator can override.
RAG_ONLY_EXECUTION_TIMEOUT_SECONDS=21600          # = SF RAGIngestion executionTimeout
RAG_ONLY_WORKLOAD_TIMEOUT_SECONDS="$RAG_ONLY_EXECUTION_TIMEOUT_SECONDS"
if [ "$RUN_MODE" = "rag-only" ] && [ "$MAX_RUNTIME_EXPLICIT" != "1" ]; then
    # +300s so the box's own shutdown watchdog is a BACKSTOP that fires after
    # the outer SF executionTimeout/cleanup, never before the sweep completes.
    MAX_RUNTIME_SECONDS=21900
fi

# ── alpha-engine-config-I5759: phase2-only alt-data budget ───────────────────
# DataPhase2 (collectors/alternative.py) cannot fit in Lambda and never could
# at the current universe size. Its wall clock is set by two module-global
# rate limiters that sleep while holding a lock, so it is SERIAL regardless of
# how many workers the ThreadPoolExecutor has:
#
#   collectors/finnhub_client.py  _finnhub_lock + _FINNHUB_MIN_INTERVAL 1.1s
#   collectors/alternative.py     _fmp_lock     + _FMP_MIN_INTERVAL     1.0s
#
# _fetch_all_alternative makes TWO _finnhub_get calls per ticker
# (stock/recommendation, stock/earnings), so the floor is 2 x 1.1 = 2.2s per
# ticker. Measured live 2026-07-30 on execution 1e856026: 2.16-2.24 s/ticker,
# FLAT across the whole run, 402 of 903 tickers done when the 900s Lambda
# MAXIMUM killed it. 903 x 2.2s = ~2000s, i.e. 2.2x a ceiling that cannot be
# raised. Adding workers cannot move a provider-imposed serial floor; the only
# correct fix is compute that can run for 33 minutes.
#
# Budget chain (load-bearing — each strictly less than the next, asserted by
# tests/test_data_phase2_spot_budget_wiring.py):
#   3600  workload run_ssm timeout      (~1.8x the measured 2000s need)
#   4200  MAX_RUNTIME_SECONDS watchdog  (spot-side shutdown BACKSTOP)
#   5400  SF executionTimeout           (covers launch + bootstrap + workload)
#   5460  SF DataPhase2 TimeoutSeconds
# If the workload budget ever meets the watchdog, systemd shuts the box down
# mid-loop and the manifest is never written — the alpha-engine-config-I5208
# failure mode, reintroduced by config drift.
PHASE2_ONLY_EXECUTION_TIMEOUT_SECONDS=5400        # = SF DataPhase2 executionTimeout
PHASE2_ONLY_WORKLOAD_TIMEOUT_SECONDS=3600
if [ "$RUN_MODE" = "phase2-only" ] && [ "$MAX_RUNTIME_EXPLICIT" != "1" ]; then
    MAX_RUNTIME_SECONDS=4200
fi

# launch-only contract: the id artifact is how the weekday SF finds the
# spot — launching without it would orphan the instance until the
# watchdog fires. KEEP_INSTANCE stays 0 until the artifact is durably
# written, so every failure before that point still terminates+retries
# via the normal cleanup/on_exit path.
ID_ARTIFACT_KEY="${ID_ARTIFACT_KEY:-}"
KEEP_INSTANCE=0
if [ "$RUN_MODE" = "launch-only" ] && [ -z "$ID_ARTIFACT_KEY" ]; then
    echo "ERROR: --launch-only requires --id-artifact-key <s3-key>" >&2
    exit 2
fi

echo "═══════════════════════════════════════════════════════════════"
echo "  Weekly Data Spot Run (mode: $RUN_MODE) — run_date $(stage_run_date)"
echo "═══════════════════════════════════════════════════════════════"
# --instance-type collapses the rotation list to a single value (legacy
# behavior). Otherwise the lib CLI rotates across INSTANCE_TYPES on
# capacity error.
if [ -n "$INSTANCE_TYPE" ]; then
    INSTANCE_TYPES="$INSTANCE_TYPE"
fi
echo "  Instance types: $INSTANCE_TYPES"
echo "  Subnets       : $SUBNETS"
echo "  AMI           : $AMI_ID"
echo "  Region        : $AWS_REGION"
echo "  Branch        : $BRANCH"
echo "  Run mode      : $RUN_MODE"
echo "  Spot attempt  : $SPOT_ATTEMPT/$MAX_SPOT_ATTEMPTS  (relaunch on confirmed spot interruption)"
echo "  Preflight-only: $PREFLIGHT_ONLY  (1 = boot + preflight + exit 0, NO fetch/write)"
echo "  S3 bucket     : $S3_BUCKET"
echo "  Transport     : SSM via lib chokepoint (python -m krepis.ssm_dispatcher)"
echo ""

# ── Preflight ───────────────────────────────────────────────────────────────
# Note: alpha-engine-lib was flipped public 2026-05-03; spot installs it
# directly from git+https with no auth required. Earlier versions of this
# script fetched a PAT from /alpha-engine/lib-token via SSM — no longer needed.

# Locate the private alpha-engine-config/data/config.yaml on the dispatcher
# so we can stage it to S3 for the spot. weekly_collector.py's load_config()
# searches /home/ec2-user/alpha-engine-config/data/config.yaml first; the
# dispatcher (ae-dashboard) clones the private config repo daily via
# boot-pull.sh.
CONFIG_SRC="/home/ec2-user/alpha-engine-config/data/config.yaml"
if [ ! -f "$CONFIG_SRC" ]; then
    CONFIG_SRC="$HOME/Development/alpha-engine-config/data/config.yaml"
fi
if [ ! -f "$CONFIG_SRC" ]; then
    echo "ERROR: dispatcher config not found at /home/ec2-user/alpha-engine-config/data/config.yaml or $HOME/Development/alpha-engine-config/data/config.yaml — is alpha-engine-config cloned + pulled?"
    exit 1
fi

# ── Launch spot ──────────────────────────────────────────────────────────────
# Capacity-resilient launch via nousergon_lib.ec2_spot (lib v0.26.0+).
# The CLI iterates (instance_type × subnet) on InsufficientInstanceCapacity /
# InsufficientHostCapacity / Unsupported / InvalidAvailabilityZone /
# SpotMaxPriceTooLow, returning the InstanceId of the first successful
# launch. Non-capacity errors (auth, AMI not found, quota) raise
# immediately. Replaces the 2026-05-22 broken-by-design hardcoded
# single-subnet + single-instance-type pattern that failed Evaluator's
# launch when us-east-1f ran out of c5.large.
# ── Cleanup + spot-interruption retry trap ──────────────────────────────────
# Installed BEFORE the launch so it uniformly covers BOTH an all-
# combinations-exhausted launch (ec2_spot rc 64) AND a mid-run
# reclamation. INSTANCE_ID / S3_STAGING are read at trap-FIRE time, so
# they pick up the values assigned after a successful launch below; both
# default empty so cleanup is a no-op if we never got that far.
INSTANCE_ID=""
S3_STAGING=""

# ── Staging teardown (config-I7442, superseding config-I7396) ───────────────
# This monolith is STILL the SF's live DataPhase2 path (spot_data_weekly.sh
# --phase2-only), so the same defect that hit PredictorBacktest on
# 2026-08-15 lives here too: run_ssm() further below points SSM's
# --output-key-prefix at "${S3_STAGING_PREFIX}/ssm-output", the only place
# a stage's full stdout/stderr survives past SSM's 24 KB GetCommandInvocation
# cap, and the two call sites this replaced ran an unguarded
# `aws s3 rm "$S3_STAGING" --recursive` in cleanup() on every exit path,
# success or failure alike. Routed through `krepis.spot_evidence teardown`
# — the one chokepoint every launcher in the fleet now calls (see
# _spot_common.sh's twin of this function) — rather than reimplemented here:
# it copies the staging prefix to `_spot_evidence/<slug>/<date>/<run-id>/`
# first and deletes staging only if that copy succeeded, and sweeps stale
# tmp/spot_<slug>/ and _spot_evidence/<slug>/ prefixes on every teardown.
teardown_staging() {
    local _exit_code="$1"
    if [ -z "${S3_STAGING:-}" ]; then
        return 0
    fi
    if "$LIB_PYTHON" -m krepis.spot_evidence teardown \
            --staging "$S3_STAGING" \
            --slug "data-weekly" \
            --exit-code "$_exit_code"; then
        return 0
    fi
    # Chokepoint unreachable (krepis pin predates spot_evidence, or a broken
    # interpreter) — RETAIN, never fall back to `aws s3 rm`. An unswept
    # prefix costs storage bounded by the next teardown's sweep; re-deleting
    # here repeats I7442. This is what makes the merge order safe on a box
    # whose krepis pin has not yet been bumped. Always `return 0`: this must
    # never change the trap's own exit status.
    echo "  spot_evidence: chokepoint unavailable via $LIB_PYTHON — S3 staging RETAINED at $S3_STAGING/ (not deleted)" >&2
    echo "    Full stage stdout/stderr: $S3_STAGING/ssm-output/" >&2
    return 0
}

cleanup() {
    local _exit_code="${1:-0}"
    if [ "$KEEP_INSTANCE" = "1" ]; then
        # launch-only success: the spot is handed to the weekday SF (id
        # artifact written); the SF's TerminateDailyDataSpot state + the
        # on-box systemd watchdog own its lifecycle from here. No workload
        # has run on THIS box yet, so teardown must not read a workload
        # exit status that was never evaluated (config-I7442).
        teardown_staging 0
        echo "  launch-only: instance $INSTANCE_ID left running (SF-owned); staging teardown reported above."
        return 0
    fi
    if [ -n "$INSTANCE_ID" ]; then
        echo ""
        echo "==> Terminating spot instance $INSTANCE_ID..."
        aws ec2 terminate-instances --instance-ids "$INSTANCE_ID" --region "$AWS_REGION" --output text > /dev/null 2>&1 || true
    fi
    teardown_staging "$_exit_code"
    [ -n "$INSTANCE_ID" ] && echo "  Instance terminated."
    return 0
}

# Echoes a non-empty reason string + returns 0 when the just-failed run
# was a CONFIRMED spot interruption — either the launcher exhausted every
# instance_type × subnet (ec2_spot rc 64) or AWS reclaimed the running
# spot (no-capacity / by-price / capacity-oversubscribed / budget still
# available). A GENUINE inner-workload failure leaves the instance
# fulfilled/running and returns 1 → NOT retryable, fails loud per the
# fail-fast posture (blind retry would mask a real collector/prune bug).
#
# alpha-engine-config#883 — the mid-run reclaim DECISION below is the lib
# chokepoint (nousergon-lib v0.65.0+; the ec2_spot module physically lives
# in the MIT krepis package now, invoked directly per config#1649 — the
# same $LIB_PYTHON venv-path + direct-krepis-module convention this file
# already uses for its capacity-resilient spot launch and its SSM
# dispatch further below). This file was the ORIGINAL reference
# implementation (PR #349) that #883 is named after; its own inline
# describe-spot-instance-requests + instance-StateReason grep had grown a
# subtly different counter/threshold convention than the backtester's and
# predictor's copies. The lib now owns the classify (describe-instances,
# run while the instance still exists) + the
# MAX_SPOT_ATTEMPTS/SF_EXECUTION_TIMEOUT-bounded decision (--json puts the
# verdict on a `relaunch` field and exits 0 whenever it reached ANY decision,
# hold included — alpha-engine-config-I7009) so all three launchers share one
# convention instead of three divergent ones.
_spot_failure_reason() {
    local rc="$1"
    # Launch-time exhaustion across all combinations (ec2_spot exit 64) —
    # no instance was ever created, so there is nothing for the lib to
    # describe-instances; the launcher's own exit code IS the
    # classification. Retained as-is: this is a launch-time-capacity
    # feature the backtester/predictor siblings don't have, not part of
    # the mid-run reclaim classifier #883 lifts to the lib.
    if [ "$rc" -eq 64 ]; then echo "launch-capacity-exhausted"; return 0; fi
    # ec2_spot exit 65: account-wide SPOT quota; on-demand is a separate
    # quota, so relaunch straight to on-demand (alpha-engine-config-I11574).
    if [ "$rc" -eq 65 ]; then echo "launch-quota-exceeded"; return 0; fi
    # Nothing launched and not a clean exit → unclassifiable, treat hard.
    [ -z "$INSTANCE_ID" ] && return 1
    # See alpha-engine-config-I7009 — migrated off the exit-code contract to --json.
    local _decide_json="" _decide_rc=0
    _decide_json="$("$LIB_PYTHON" -m krepis.ec2_spot relaunch-decision \
        --instance-id "$INSTANCE_ID" \
        --region "$AWS_REGION" \
        --attempt "$SPOT_ATTEMPT" \
        --max-attempts "$MAX_SPOT_ATTEMPTS" \
        ${SF_EXECUTION_TIMEOUT:+--sf-execution-timeout "$SF_EXECUTION_TIMEOUT" --per-attempt-seconds "$MAX_RUNTIME_SECONDS"} \
        --json \
        2>/dev/null)" || _decide_rc=$?
    [ "$_decide_rc" -eq 0 ] || return 1   # CLI failed to answer -> treat as hold (do not relaunch)
    local _relaunch="" _class=""
    read -r _relaunch _class <<<"$(printf '%s' "$_decide_json" | "$LIB_PYTHON" -c 'import json,sys; d=json.load(sys.stdin); print("1" if d.get("relaunch") else "0", d.get("classification") or "none")')" || true
    echo "  spot relaunch-decision (attempt $SPOT_ATTEMPT/$MAX_SPOT_ATTEMPTS): $_decide_json" >&2
    # Record EVERY confirmed reclaim, hold verdicts included, so the next
    # launch in this run — this script's own relaunch or the SF's re-issue —
    # demotes the reclaimed pool (alpha-engine-config-I11565). stderr/file only.
    if [ "$_class" = "reclaim" ]; then
        spot_record_reclaim "$INSTANCE_ID" "data-weekly-${RUN_MODE:-}" || true
    fi
    [ "$_relaunch" = "1" ] || return 1
    echo "confirmed-reclaim${_decide_json:+ ($_decide_json)}"
}

on_exit() {
    local rc=$?
    # Classify BEFORE cleanup() terminates the instance, while the spot
    # request status is still queryable.
    local reason=""
    if [ "$rc" -ne 0 ]; then
        reason="$(_spot_failure_reason "$rc")" || reason=""
    fi
    cleanup "$rc"
    if [ "$rc" -ne 0 ] && [ -n "$reason" ] && [ "$SPOT_ATTEMPT" -lt "$MAX_SPOT_ATTEMPTS" ]; then
        # Record the absorbed interruption on a named CloudWatch surface
        # (fail-loud posture: the retry is observable, never silent).
        aws cloudwatch put-metric-data \
            --namespace "AlphaEngine" \
            --metric-name "SpotInterruptionRetry" \
            --dimensions "Process=data-weekly" \
            --value 1 --unit "Count" \
            --region "$AWS_REGION" 2>/dev/null || true
        echo "" >&2
        echo "==> Spot interruption (reason=$reason) on attempt $SPOT_ATTEMPT/$MAX_SPOT_ATTEMPTS — relaunching a fresh spot in ${SPOT_RETRY_BACKOFF_SECONDS}s..." >&2
        sleep "$SPOT_RETRY_BACKOFF_SECONDS"
        trap - EXIT
        # SPOT_RELAUNCH_CAUSE tells the next attempt it is a relaunch, so the
        # final one launches on-demand (_spot_relaunch.sh, rule 2).
        SPOT_RELAUNCH_CAUSE="$(spot_relaunch_cause "$reason")"
        export SPOT_RELAUNCH_CAUSE
        SPOT_ATTEMPT=$((SPOT_ATTEMPT + 1)) exec bash "$0" ${ORIG_ARGS[@]+"${ORIG_ARGS[@]}"}
    fi
    if [ "$rc" -ne 0 ] && [ -n "$reason" ]; then
        echo "ERROR: spot interruption (reason=$reason) persisted across all $MAX_SPOT_ATTEMPTS attempt(s) — giving up. The weekly pipeline fails loud; redrive once spot capacity returns." >&2
    fi
    exit "$rc"
}
trap on_exit EXIT

# ── Declared instance-type allow-list (alpha-engine-config-I11227) ───────────
# Mirrors the single source,
# nous-ergon-ops/infrastructure/iam/spot-launch-declared-instance-types.json,
# from which the executor and dashboard roles' ec2:RunInstances
# `ec2:InstanceType` condition values are asserted. These launchers live in
# PUBLIC repos and must not read a private file at runtime, so the list is
# duplicated here and held in lockstep by that repo's
# tests/test_spot_launch_instance_type_allowlist.py, which reads THIS constant
# out of the public repo and fails on divergence in either direction.
# Adding a type is a two-PR change: the declared file first, this constant
# second. Without this check the operator sees an opaque UnauthorizedOperation
# from RunInstances and nothing naming the list that refused it.
ALLOWED_INSTANCE_TYPES="c5.2xlarge,c5.large,c5.xlarge,c5a.large,c6a.large,c6i.2xlarge,c6i.large,c6i.xlarge,c7a.large,c7i.large,m5.large,m5.xlarge,m5a.large,m5a.xlarge,m6i.large,m6i.xlarge,r5.large,r5a.large,r6i.large"

# Refuse, before any AWS call, a type IAM will refuse. Placed at the single
# krepis.ec2_spot chokepoint rather than at argument parsing so that every
# later override — a RAM floor, `--instance-type`, a per-stage INSTANCE_TYPES
# assignment — is covered by construction rather than by remembering to add a
# second check next to it.
spot_assert_instance_types_allowed() {
    local _bad="" _t
    for _t in $(echo "${1:-}" | tr ',' ' '); do
        case ",${ALLOWED_INSTANCE_TYPES}," in
            *",${_t},"*) ;;
            *) _bad="${_bad} ${_t}" ;;
        esac
    done
    if [ -z "$_bad" ]; then return 0; fi
    echo "ERROR: instance type(s) not on the spot-launch allow-list:${_bad}" >&2
    echo "       allow-list: ${ALLOWED_INSTANCE_TYPES}" >&2
    echo "       declared in: the nous-ergon-ops repo, spot-launch-declared-instance-types (beside the role policies)" >&2
    echo "       mirrored in: this script's ALLOWED_INSTANCE_TYPES constant" >&2
    echo "       ec2:RunInstances would refuse this launch with UnauthorizedOperation" >&2
    echo "       (alpha-engine-config-I11227). Add the type to the declared file and to" >&2
    echo "       every mirrored constant, or pick one from the list above." >&2
    return 1
}

spot_assert_instance_types_allowed "$INSTANCE_TYPES" || exit 2
# Demote pools this run already saw reclaimed; the final attempt of a
# relaunch chain goes on-demand (alpha-engine-config-I11565, _spot_relaunch.sh).
spot_launch_plan
echo "==> Requesting ${_SPOT_PLAN_MARKET} instance (lib CLI rotation: types=[$_SPOT_PLAN_TYPES], subnets=[$_SPOT_PLAN_SUBNETS], attempt $SPOT_ATTEMPT/$MAX_SPOT_ATTEMPTS)..."

INSTANCE_ID=$("$LIB_PYTHON" -m krepis.ec2_spot launch \
    --types "$_SPOT_PLAN_TYPES" \
    --subnets "$_SPOT_PLAN_SUBNETS" \
    "${_SPOT_PLAN_MARKET_ARGS[@]}" \
    --image-id "$AMI_ID" \
    --key-name "$KEY_NAME" \
    --security-group "$SECURITY_GROUP" \
    --iam-profile "$IAM_PROFILE" \
    --name "alpha-engine-data-$( [ "$RUN_MODE" = "launch-only" ] && echo daily || echo weekly )-$(date +%Y%m%d)" \
    --region "$AWS_REGION")
ec2_spot_rc=$?
if [ "$ec2_spot_rc" -ne 0 ] || [ -z "$INSTANCE_ID" ]; then
    if [ "$ec2_spot_rc" -eq 64 ]; then
        echo "ERROR: capacity exhausted across all instance_type × subnet combinations. Wait + retry, or expand the lists." >&2
    fi
    if [ "$ec2_spot_rc" -eq 0 ]; then
      # rc=0 with an EMPTY instance id = the launch layer produced nothing
      # (e.g. the guard-less `-m nousergon_lib.ec2_spot` shim no-op,
      # config#1646 — closed at this launcher's transport by the krepis
      # migration, config#1649). `${ec2_spot_rc:-1}` defaults only when UNSET — a
      # captured 0 passed through and the SF recorded a silent success
      # on 2026-07-03. An empty id must always fail loud.
      echo "ERROR: ec2_spot launch exited 0 without an instance id — failing loud (config#1646)" >&2
      ec2_spot_rc=1
    fi
    exit "$ec2_spot_rc"
fi

echo "  Instance ID: $INSTANCE_ID"
spot_capture_launched_pool "$INSTANCE_ID"

RUN_ID="$(date +%Y%m%dT%H%M%SZ)-${INSTANCE_ID}"
S3_STAGING_PREFIX="tmp/spot_data_weekly/${RUN_ID}"
# S3_STAGING is consumed by cleanup() (declared with the on_exit trap
# above); assigning it here arms staging-prefix removal now that the
# launch succeeded. (S3 lifecycle on tmp/ is the belt-and-suspenders if
# the trap never fires.)
S3_STAGING="s3://${S3_BUCKET}/${S3_STAGING_PREFIX}"

echo "==> Waiting for instance to enter running state..."
aws ec2 wait instance-running --instance-ids "$INSTANCE_ID" --region "$AWS_REGION"

# Stage alpha-engine-config/data/config.yaml to S3 (spot pulls via its
# IAM role's existing s3:GetObject grant). Replaces the pre-2026-05-27
# SCP path — no ssh key, no port-22 inbound, no scp.
echo "==> Staging alpha-engine-config/data/config.yaml → ${S3_STAGING}/config.yaml"
aws s3 cp "$CONFIG_SRC" "${S3_STAGING}/config.yaml" --region "$AWS_REGION" --quiet

# ── Wait for the SSM agent to register ────────────────────────────────────────
# Replaces the old SSH-readiness poll. AL2023 ships the SSM agent; with the
# instance profile's AmazonSSMManagedInstanceCore (in alpha-engine-executor-profile)
# it registers within ~1 min.
echo "==> Waiting for SSM agent to come Online..."
for i in $(seq 1 36); do  # 36 × 5s = 180s budget
    ping=$(aws ssm describe-instance-information \
        --filters "Key=InstanceIds,Values=$INSTANCE_ID" \
        --query 'InstanceInformationList[0].PingStatus' \
        --output text --region "$AWS_REGION" 2>/dev/null || true)
    if [ "$ping" = "Online" ]; then
        echo "  SSM agent Online."
        break
    fi
    if [ "$i" -eq 36 ]; then
        echo "ERROR: SSM agent not Online after 180s (instance $INSTANCE_ID)"
        exit 1
    fi
    sleep 5
done

# ── SSM dispatch primitive (lib chokepoint) ──────────────────────────────────
# run_ssm "<description>" [timeout_seconds] <<HEREDOC ... HEREDOC
#
# Thin wrapper around `python -m krepis.ssm_dispatcher run` (lib
# v0.35.0+ as nousergon_lib.ssm_dispatcher; invoked directly via krepis
# per config#1649 — the nousergon_lib re-export shim is guard-less under
# `python -m` on lib >=0.81.0 and silently no-ops). The lib base64-wraps
# the script body (read from stdin via the `--script-stdin` flag) for
# AWS-RunShellScript transport, polls
# get-command-invocation, streams StandardOutputContent delta to this
# process's stdout, and propagates the inner script's exit status (0 on
# Success; 1 on Failed/TimedOut/Cancelled). Full stdout/stderr beyond
# SSM's 24KB inline cap is written to the --output-bucket /
# --output-key-prefix for post-mortem.
#
# Stdin-fed by design: the spot script bodies contain shell metachars
# (apostrophes in comments, `$(...)` inside `aws ssm get-parameter
# --query 'Parameter.Value'` invocations, etc.) which break the
# `"$(cat <<HEREDOC ... HEREDOC)"` command-substitution pattern that
# alpha-engine-predictor's pre-lift run_ssm helper used. Reading from
# stdin keeps the body verbatim — the dispatcher's bash parser doesn't
# scan it for quote/paren balance. Callers pipe a heredoc directly:
#
#     run_ssm "bootstrap" 600 <<BOOTSTRAP
#     set -eo pipefail
#     ...
#     BOOTSTRAP
#
# The `InvocationDoesNotExist` registration race (2026-05-23 SF event 16
# substrate weakness) is handled inside the lib — first ~60s after
# SendCommand maps to "Pending" status; later occurrences are terminal
# failure.
#
# L394 cascade: --diagnostics-bucket + --diagnostics-prefix activate the
# lib v0.39.0 chokepoint that writes a JSON failure record (status +
# command_id + 4KB stdout/stderr tails + instance_id) to
# s3://${S3_BUCKET}/_spot_diagnostics/ae-data/{YYYY-MM-DD}.json on
# terminal non-Success (Failed / TimedOut / Cancelled / Cancelling /
# TerminalError). Best-effort write inside the lib — S3 failure is
# swallowed; the inner SSM exit code is preserved. No-op on Success
# (substrate is failure-only).
run_ssm() {
    local description="$1" timeout_s="${2:-3600}"
    "$LIB_PYTHON" -m krepis.ssm_dispatcher run \
        --instance-id "$INSTANCE_ID" \
        --description "data-weekly: $description" \
        --timeout "$timeout_s" \
        --output-bucket "$S3_BUCKET" \
        --output-key-prefix "${S3_STAGING_PREFIX}/ssm-output" \
        --region "$AWS_REGION" \
        --diagnostics-bucket "$S3_BUCKET" \
        --diagnostics-prefix "_spot_diagnostics/ae-data" \
        --script-stdin
}

# Each run_ssm step is a fresh SSM shell with a minimal env. The
# .env-deprecation arc deleted the sourced .env, so AWS_REGION /
# AWS_DEFAULT_REGION (which boto3 + nousergon_lib.preflight.check_env_vars
# require) are no longer set unless each step's export line sets them.
# Same #247 regression as sibling spot scripts. System is single-region
# us-east-1 (matches this file's own ${AWS_REGION:-us-east-1} defaults).
# Origin: 2026-05-16 Saturday SF DataPhase1 preflight failure.
#
# PYTHON_BIN is exported per-block so downstream bash scripts
# (rag/pipelines/run_weekly_ingestion.sh) inherit the interpreter the
# bootstrap installed. AL2023 spots install python3.12 but have no bare
# `python` symlink — the RAG script's `python -m ...` fails without this.
# Origin: 2026-04-17 Saturday SF failure in RAG step-0 preflight.
#
# STRICT resolution, never a fallback (alpha-engine-config-I7372). This block
# used to read
#
#     command -v python3.12 >/dev/null && PYTHON_BIN=python3.12 || PYTHON_BIN=python3
#
# and it is included in EVERY run_ssm step in this file, not only the
# bootstrap — so a box where the python3.12 install failed did not fail the
# bootstrap, it silently ran the whole weekly workload on the AMI's python3.
# requirements.txt is resolved against 3.12; a different interpreter resolves
# different wheels, and the first symptom is an ImportError or a subtly
# different numpy/pyarrow several steps later. The bootstrap now INSTALLS and
# ASSERTS python3.12 (krepis.spot_bootstrap's interpreter block exits 1 when
# it is absent after the install), so by the time any of these steps runs the
# interpreter is a guarantee — and if that guarantee is ever broken, this
# fails loudly here rather than degrading quietly.
read -r -d '' ENV_SOURCE <<'ENV_EOF' || true
export HOME=/home/ec2-user
export XDG_CACHE_HOME=/tmp
export AWS_REGION=us-east-1
export AWS_DEFAULT_REGION=us-east-1
# Router addressing (alpha-engine-config-I7409) - undeclared before this, krepis defaulted to
# exec_context=laptop and RouterUnresolvable'd every flow-doctor diagnosis call on this box.
export KREPIS_EXEC_CONTEXT=ec2
export KREPIS_LITELLM_PROXY_URL=https://router.nousergon.ai:8443
export KREPIS_ROUTER_CREDENTIAL_SECRET=ROUTER_CONSUMER_DATA
# The model registry krepis.router resolves flow-doctor's diagnosis group from:
# the copy published daily for the Director and the crucible-v2 boxes. A failed
# fetch costs the diagnosis (krepis then names the missing file), never the step.
export LLM_MODEL_REGISTRY_PATH=/tmp/llm-routing/LLM_MODEL_REGISTRY.yaml
mkdir -p /tmp/llm-routing
[ -s "$LLM_MODEL_REGISTRY_PATH" ] || aws s3 cp --only-show-errors s3://alpha-engine-research/director/LLM_MODEL_REGISTRY.yaml "$LLM_MODEL_REGISTRY_PATH" \
    || echo "WARN: model registry fetch failed; flow-doctor diagnosis will not resolve" >&2
if ! command -v python3.12 >/dev/null 2>&1; then
    echo "ERROR: python3.12 not found on this spot — the bootstrap installs and asserts it. Refusing to fall back to the AMI python3: requirements.txt is resolved against 3.12 and the wheels differ (alpha-engine-config-I7372)." >&2
    exit 1
fi
PYTHON_BIN=python3.12
export PYTHON_BIN
ENV_EOF

# ── Bootstrap spot: watchdog + python + git + clone + config ────────────────
# Rendered by krepis.spot_bootstrap (alpha-engine-config-I6922 / I7372), not
# built as an inline heredoc. This file was the LAST shell copy of the fleet's
# spot bootstrap in this repo; `_spot_common.sh` cut over in #1388 and this
# one is the retired monolith path, still maintained as the manual-rerun and
# --phase2-only entry point, so a divergence here is a divergence nobody
# exercises until the week they need it.
#
# The two copies were forks of each other's failure modes, which is the exact
# shape the shared renderer ends:
#   - THIS file armed a transient `systemd-run --on-active` hard-timeout timer
#     and never installed the `ec2-spot-watchdog` UNIT, so it was uncovered
#     against "the SSM agent died and nothing can ever reach this box again".
#   - `_spot_common.sh` installed the unit and never armed a timer, so it was
#     uncovered against "the workload itself hung".
# The renderer emits BOTH, always together (they are separate guarantees, not
# alternatives), so this cutover GAINS the SSM-liveness watchdog while keeping
# the hard cap `--max-runtime-seconds "$MAX_RUNTIME_SECONDS"` arms below. The
# timer's unit name changes `alpha-engine-watchdog` -> `ec2-spot-hard-timeout`
# (the fleet name); nothing in this repo or the SF definitions reads it.
#
# Two behaviour changes worth naming, both deliberate hardening:
#   1. Arming the timer is now FATAL if `systemd-run` fails. It used to run
#      bare under `set -e` (so a failure did abort) but the renderer makes the
#      message explicit — "the cap could not be armed" is precisely the state
#      in which an uncapped spot must not start.
#   2. The interpreter is installed and then ASSERTED: `command -v python3.12`
#      absent after the install exits 1, instead of the old silent slide onto
#      the AMI's python3 via `$PYTHON_BIN` (see the ENV_SOURCE block above).
#
# Watchdog rationale, unchanged: dispatcher-side `trap cleanup EXIT` only
# fires when THIS script exits cleanly. If the dispatcher SSM command is
# cancelled, the dispatcher EC2 is stopped mid-run, or the shell gets
# SIGKILLed, the trap never runs and the spot orphans until manually
# terminated. Hit 3 times in April 2026 (~$20 orphan each). AL2023's
# InstanceInitiatedShutdownBehavior for spots defaults to terminate, so
# shutdown = instance goes away.
#
# Repo URL, branch and region are passed as LAUNCHER-SIDE LITERALS rather than
# left for the remote shell to expand — the class that cost
# crucible-predictor#463 (`git clone --branch ${BRANCH} ${REPO_URL}` where the
# value was interpolated into the heredoc but never exported, so the clone ran
# against an empty string) cannot occur when the value is baked in.
echo "==> Bootstrapping spot (watchdog, hard timeout, python, clone, config)..."
_BOOTSTRAP_SCRIPT="$("$LIB_PYTHON" -m krepis.spot_bootstrap render \
    --repo-url https://github.com/nousergon/nousergon-data.git \
    --checkout /home/ec2-user/alpha-engine-data \
    --branch "${BRANCH:-main}" \
    --region "${AWS_REGION:-us-east-1}" \
    --max-runtime-seconds "$MAX_RUNTIME_SECONDS" \
    --export "S3_STAGING=${S3_STAGING}" \
    --config-copy config.yaml:/home/ec2-user/alpha-engine-config/data/config.yaml)"
printf '%s\n' "$_BOOTSTRAP_SCRIPT" | run_ssm "bootstrap" 600

# ── Install python deps ─────────────────────────────────────────────────────
echo "==> Installing Python dependencies..."
run_ssm "deps" 900 <<DEPS
set -eo pipefail
${ENV_SOURCE}
cd /home/ec2-user/alpha-engine-data

PIP="\$PYTHON_BIN -m pip"
\$PIP install --upgrade pip -q
\$PIP install -q -r requirements.txt

echo "Dependencies installed."
DEPS

# ── Gitleaks binary + DLP preflight gate ─────────────────────────────────────
# krepis.session_dlp shells out to the gitleaks BINARY on every LLM call
# (flow-doctor diagnosis runs on this box) and fails CLOSED when it is
# absent — a Go binary `pip install -r requirements.txt` above cannot provide
# (alpha-engine-config-I10370). Pin mirrors the fleet standard exactly (same
# version, same sha256, same release asset) as nous-ergon-ops/
# alpha-engine-dashboard/infrastructure/provisioning/bootstrap.sh,
# nous-ergon-ops/infrastructure/cloudformation/crucible-v2.yaml, and
# alpha-engine-config/infrastructure/groom_spot_bootstrap.sh — bump all in
# lockstep, never independently. `python -m krepis.session_dlp preflight`
# (krepis-PR211) runs as a BOOT GATE, not deferred to the first LLM call:
# a scanner that cannot be verified aborts the boot loudly (fail-closed
# stays; this makes the binary present so it no longer fires on every boot).
# This file does not source _spot_common.sh (see the header), so the same
# block lives here directly rather than via install_gitleaks_dlp() — now
# including that function's diagnosis-transport preflight (I10880), kept in
# lockstep with it for the same reason the gitleaks pin is.
echo "==> Installing gitleaks + running DLP + diagnosis-transport preflight gates..."
run_ssm "gitleaks-dlp" 300 <<'GITLEAKS_DLP'
set -euo pipefail
GITLEAKS_VERSION=8.30.1
GITLEAKS_SHA256=551f6fc83ea457d62a0d98237cbad105af8d557003051f41f3e7ca7b3f2470eb
if ! command -v gitleaks >/dev/null 2>&1; then
  echo "installing gitleaks ${GITLEAKS_VERSION}..."
  curl -fsSL -o /tmp/gitleaks.tar.gz \
    "https://github.com/gitleaks/gitleaks/releases/download/v${GITLEAKS_VERSION}/gitleaks_${GITLEAKS_VERSION}_linux_x64.tar.gz"
  echo "${GITLEAKS_SHA256}  /tmp/gitleaks.tar.gz" | sha256sum -c -
  sudo tar -xzf /tmp/gitleaks.tar.gz -C /usr/local/bin gitleaks
  sudo chmod +x /usr/local/bin/gitleaks
  rm -f /tmp/gitleaks.tar.gz
fi
command -v gitleaks >/dev/null 2>&1 || { echo "FATAL: gitleaks binary unavailable after install (fail-closed)" >&2; exit 1; }
command -v python3.12 >/dev/null 2>&1 || { echo "FATAL: python3.12 not found — cannot run the DLP preflight gate" >&2; exit 1; }
PYTHON_BIN=python3.12
if ! "$PYTHON_BIN" -m krepis.session_dlp preflight; then
  echo "FATAL: DLP preflight failed (gitleaks binary/config not ready) — refusing to proceed, same fail-closed posture as the proxy's own missing-config guard" >&2
  exit 1
fi
echo "DLP preflight OK."
# alpha-engine-config-I10880: flow-doctor's `diagnosis.provider: router` wire
# imports `openai` at call time (flow_doctor/diagnosis/provider.py's
# RouterProvider), not at import time, so a missing package was never caught
# until the first real diagnosis — on the production data-collector flow
# (this script also bootstraps the `shadow-weekday` box, dispatched by
# infrastructure/lambdas/data-spot-dispatcher). requirements.txt now
# declares it (krepis[openai] pin); this boot gate catches future drift the
# same way the DLP gate above does: fail closed at boot, not at the first
# LLM call.
if ! "$PYTHON_BIN" -c "import openai" 2>/dev/null; then
  echo "FATAL: openai package (flow-doctor diagnosis router wire) not installed — every flow-doctor diagnosis on this box would fail closed at the first real failure instead of at boot" >&2
  exit 1
fi
echo "Diagnosis-transport preflight OK."
GITLEAKS_DLP
echo "  Gitleaks installed, DLP + diagnosis-transport preflight OK."

# ── Launch-only: hand the bootstrapped spot to the weekday SF ────────────────
# config#1807: the weekday pre-open data phase (MorningEnrich +
# MorningArcticAppend) runs on this spot instead of the trading box, whose
# 2026-07-06 swap-thrash starved its own SSM agent and blocked RunDaemon at
# market open. (ChronicGapSelfHeal, formerly also on-trading, was removed
# entirely per alpha-engine-config-I2717 2026-07-16 — it now runs as part of
# the standalone --daily-heal workload, off both the trading box and this
# per-workload spot lifecycle.) This mode ends at the exact point
# the per-state workload dispatch would begin: the SF owns the workloads
# (per-state granularity + liveness polling + skip flags preserved) and
# the termination; the bootstrap watchdog above (MAX_RUNTIME_SECONDS,
# pass --max-runtime-seconds 10800 from the SF) is the orphan backstop if
# the SF dies without reaching TerminateDailyDataSpot.
if [ "$RUN_MODE" = "launch-only" ]; then
    echo "==> launch-only: writing instance-id artifact s3://${S3_BUCKET}/${ID_ARTIFACT_KEY}"
    printf '{"instance_id": "%s", "launched_at": "%s", "mode": "launch-only", "max_runtime_seconds": %s}\n' \
        "$INSTANCE_ID" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$MAX_RUNTIME_SECONDS" \
        | aws s3 cp - "s3://${S3_BUCKET}/${ID_ARTIFACT_KEY}" --region "$AWS_REGION" --only-show-errors
    # Verify the write landed before disarming termination — an unreadable
    # artifact means the SF can never find the spot (fail loud + terminate).
    aws s3api head-object --bucket "$S3_BUCKET" --key "$ID_ARTIFACT_KEY" --region "$AWS_REGION" > /dev/null
    KEEP_INSTANCE=1
    echo "==> launch-only complete: $INSTANCE_ID running, artifact written."
    exit 0
fi

# ── Smoke-only: imports + --phase 1 --dry-run ────────────────────────────────
if [ "$RUN_MODE" = "smoke-only" ]; then
    echo ""
    echo "═══════════════════════════════════════════════════════════════"
    echo "  SMOKE TEST"
    echo "═══════════════════════════════════════════════════════════════"
    run_ssm "smoke" 1800 <<SMOKE
set -eo pipefail
${ENV_SOURCE}
cd /home/ec2-user/alpha-engine-data

echo "==> Smoke: python import weekly_collector"
\$PYTHON_BIN -c "import weekly_collector; print('import OK')"

echo ""
echo "==> Smoke: python import builders.prune_delisted_tickers"
\$PYTHON_BIN -c "from builders import prune_delisted_tickers; print('import OK')"

echo ""
echo "==> Smoke: weekly_collector.py --phase 1 --dry-run"
# Show full output (was tail -30 — truncated error tracebacks from early
# collectors so their failure mode was invisible during debugging).
\$PYTHON_BIN weekly_collector.py --phase 1 --dry-run 2>&1
SMOKE

    echo "==> Smoke complete — instance will be terminated."
    exit 0
fi

# ── RAG-smoke-only: SSM fetch + preflight + submodule imports + dry-run ──────
# Exercises the RAG-via-SSM path end-to-end on a real AL2023 spot without
# hitting production external state (no SEC fetches, no Voyage embeddings,
# no Postgres writes — everything gated by --dry-run in the submodules).
# Validates:
#   1. IAM: spot can fetch the 4 RAG secrets from SSM
#   2. PYTHON_BIN resolution under python3.12 on AL2023
#   3. All 5 env vars pass rag/preflight.py::RAGPreflight.check_env_vars
#   4. All 4 RAG submodules import under python3.12
#   5. run_weekly_ingestion.sh --dry-run executes each pipeline's CLI path
# Does NOT validate: Postgres reachability (dry-run doesn't connect),
# external API quotas (dry-run doesn't hit them), runtime bugs that only
# trigger on production-shape data.
if [ "$RUN_MODE" = "rag-smoke-only" ]; then
    echo ""
    echo "═══════════════════════════════════════════════════════════════"
    echo "  RAG SMOKE TEST"
    echo "═══════════════════════════════════════════════════════════════"
    run_ssm "rag-smoke" 1800 <<RAG_SMOKE
set -eo pipefail
${ENV_SOURCE}
cd /home/ec2-user/alpha-engine-data

echo "==> RAG smoke: fetching secrets from SSM"
for name in VOYAGE_API_KEY FINNHUB_API_KEY EDGAR_IDENTITY RAG_DATABASE_URL; do
    val=\$(aws ssm get-parameter --name /alpha-engine/\$name --with-decryption --query 'Parameter.Value' --output text --region "\${AWS_REGION:-us-east-1}" 2>/dev/null || echo "")
    if [ -z "\$val" ]; then
        echo "ERROR: could not fetch /alpha-engine/\$name from SSM" >&2
        exit 1
    fi
    export \$name="\$val"
    unset val
done
echo "RAG secrets fetched: VOYAGE_API_KEY, FINNHUB_API_KEY, EDGAR_IDENTITY, RAG_DATABASE_URL"

echo ""
echo "==> RAG smoke: preflight env-var check"
\$PYTHON_BIN -m rag.preflight

echo ""
echo "==> RAG smoke: import all 4 RAG submodules"
\$PYTHON_BIN -c "
import rag.pipelines.ingest_sec_filings
import rag.pipelines.ingest_8k_filings
import rag.pipelines.ingest_theses
import rag.pipelines.filing_change_detection
print('all 4 rag submodules imported OK')
"

echo ""
echo "==> RAG smoke: run_weekly_ingestion.sh --dry-run"
bash rag/pipelines/run_weekly_ingestion.sh --dry-run 2>&1
RAG_SMOKE

    echo "==> RAG smoke complete — instance will be terminated."
    exit 0
fi

# ── RAG-only: skip DataPhase1, run only RAG ingestion ───────────────────────
# Use when DataPhase1 succeeded earlier (e.g. last Saturday's SF cleared
# DataPhase1 but RAG failed downstream and needs a standalone re-run). Fetches
# secrets from SSM, runs the real (non-dry-run) RAG ingestion, emits only the
# rag-ingestion heartbeat so CloudWatch state accurately reflects what ran.
if [ "$RUN_MODE" = "rag-only" ]; then
    if [ "$PREFLIGHT_ONLY" = "1" ]; then
        echo ""
        echo "═══════════════════════════════════════════════════════════════"
        echo "  RAG-ONLY PREFLIGHT-ONLY (boot + RAG preflight, NO fetch/write)"
        echo "═══════════════════════════════════════════════════════════════"
        # Friday shell-run dry path. Fetch the 4 RAG secrets from SSM (so
        # rag.preflight's check_env_vars sees them) then run ONLY step 0
        # (rag.preflight: check_env_vars + check_s3_bucket HEAD — read-only,
        # no fetch, no write) and exit 0 BEFORE any ingest pipeline. The
        # run_weekly_ingestion.sh --preflight-only path exits 0 right
        # after `python -m rag.preflight` and before Step 1
        # (ingest_sec_filings) — proof that no ingest_*/embedding/Postgres
        # write code path is reachable. Heartbeat is deliberately NOT
        # emitted (a preflight is not a completed ingestion).
        run_ssm "rag-only-preflight" 900 <<RAG_ONLY_PREFLIGHT
set -eo pipefail
${ENV_SOURCE}
cd /home/ec2-user/alpha-engine-data

echo "──────────────────────────────────────────────────────────────"
echo "Fetching RAG secrets from SSM at \$(date)"
echo "──────────────────────────────────────────────────────────────"
for name in VOYAGE_API_KEY FINNHUB_API_KEY EDGAR_IDENTITY RAG_DATABASE_URL; do
    val=\$(aws ssm get-parameter --name /alpha-engine/\$name --with-decryption --query 'Parameter.Value' --output text --region "\${AWS_REGION:-us-east-1}" 2>/dev/null || echo "")
    if [ -z "\$val" ]; then
        echo "ERROR: could not fetch /alpha-engine/\$name from SSM — required for RAG preflight" >&2
        exit 1
    fi
    export \$name="\$val"
    unset val
done
echo "RAG secrets fetched: VOYAGE_API_KEY, FINNHUB_API_KEY, EDGAR_IDENTITY, RAG_DATABASE_URL"

echo ""
echo "──────────────────────────────────────────────────────────────"
echo "Starting rag/pipelines/run_weekly_ingestion.sh --preflight-only at \$(date)"
echo "──────────────────────────────────────────────────────────────"
if ! bash rag/pipelines/run_weekly_ingestion.sh --preflight-only 2>&1; then
    echo "ERROR: RAG preflight failed (bootstrap-class breakage caught ~12h before Saturday)." >&2
    exit 1
fi
echo "RAG preflight-only OK at \$(date)"
RAG_ONLY_PREFLIGHT

        echo ""
        echo "═══════════════════════════════════════════════════════════════"
        echo "  RAG preflight-only complete (NO fetch/write). Instance will be terminated."
        echo "═══════════════════════════════════════════════════════════════"
        exit 0
    fi

    echo ""
    echo "═══════════════════════════════════════════════════════════════"
    echo "  RAG-ONLY RUN (skipping DataPhase1)"
    echo "═══════════════════════════════════════════════════════════════"
    run_ssm "rag-only" "$RAG_ONLY_WORKLOAD_TIMEOUT_SECONDS" <<RAG_ONLY
set -eo pipefail
${ENV_SOURCE}
cd /home/ec2-user/alpha-engine-data

# ── Spot-side log capture ────────────────────────────────────────────
# SSM get-command-invocation caps StandardOutputContent at 24KB; the lib
# CLI's --output-bucket captures the full inline-cap stdout in
# ${S3_STAGING}/ssm-output/. For an additional belt-and-suspenders
# per-mode log we ALSO tee into /tmp/rag-ingestion.log + upload to S3
# on ANY exit path. Origin: 2026-05-03 SF failure where the
# postflight error message was past the SSM truncation cutoff and the
# spot was already gone by the time triage started.
LOG_FILE=/tmp/rag-ingestion.log
exec > >(tee -a "\$LOG_FILE") 2>&1
upload_log() {
    local exit_code=\$?
    local s3_key="health/rag_ingestion_log/\$(date +%Y-%m-%d)/\$(date +%Y%m%dT%H%M%SZ -u)-exit\${exit_code}.log"
    aws s3 cp "\$LOG_FILE" "s3://${S3_BUCKET}/\$s3_key" --region "\${AWS_REGION:-us-east-1}" 2>/dev/null \\
        && echo "[log-upload] s3://${S3_BUCKET}/\$s3_key" \\
        || echo "[log-upload] WARNING: failed to upload \$LOG_FILE to S3"
}
trap upload_log EXIT

echo "──────────────────────────────────────────────────────────────"
echo "Fetching RAG secrets from SSM at \$(date)"
echo "──────────────────────────────────────────────────────────────"
for name in VOYAGE_API_KEY FINNHUB_API_KEY EDGAR_IDENTITY RAG_DATABASE_URL; do
    val=\$(aws ssm get-parameter --name /alpha-engine/\$name --with-decryption --query 'Parameter.Value' --output text --region "\${AWS_REGION:-us-east-1}" 2>/dev/null || echo "")
    if [ -z "\$val" ]; then
        echo "ERROR: could not fetch /alpha-engine/\$name from SSM — required for RAG ingestion" >&2
        exit 1
    fi
    export \$name="\$val"
    unset val
done
echo "RAG secrets fetched: VOYAGE_API_KEY, FINNHUB_API_KEY, EDGAR_IDENTITY, RAG_DATABASE_URL"

echo ""
echo "──────────────────────────────────────────────────────────────"
echo "Starting rag/pipelines/run_weekly_ingestion.sh at \$(date)"
echo "──────────────────────────────────────────────────────────────"
if ! bash rag/pipelines/run_weekly_ingestion.sh 2>&1; then
    echo "ERROR: run_weekly_ingestion.sh failed." >&2
    exit 1
fi
echo "RAGIngestion complete at \$(date)"
RAG_ONLY

    echo ""
    echo "═══════════════════════════════════════════════════════════════"
    echo "  RAG-only run complete. Instance will be terminated."
    echo "═══════════════════════════════════════════════════════════════"

    aws cloudwatch put-metric-data \
        --namespace "AlphaEngine" \
        --metric-name "Heartbeat" \
        --dimensions "Process=rag-ingestion" \
        --value 1 --unit "Count" \
        --region "${AWS_REGION:-us-east-1}" 2>/dev/null \
        && echo "Heartbeat emitted: rag-ingestion" \
        || echo "WARNING: Failed to emit heartbeat for rag-ingestion (non-fatal)"
    exit 0
fi

# ── Phase2-only run (SF state DataPhase2) ───────────────────────────────────
# alpha-engine-config-I5759. Mirrors the rag-only block above: a self-contained
# workload that runs on its own spot, emits its own heartbeat, and exits — so a
# DataPhase2 failure costs nothing already spent by DataPhase1 or RAGIngestion.
#
# No secret pre-fetch block (unlike rag-only): every provider key this phase
# touches is resolved at call time through nousergon_lib.secrets.get_secret,
# which reads SSM directly under the box's instance role. rag-only pre-fetches
# only because rag.preflight's check_env_vars asserts on os.environ.
#
# NOT given a spot-orphan-reaper WATCH_KINDS row, deliberately: this box is the
# same class as DataPhase1's and RAGIngestion's — bounded by the systemd
# watchdog armed in the bootstrap step and by the dispatcher's cleanup trap —
# and neither sibling carries one. The reaper's watch-kind rows cover the four
# box classes with no dispatcher holding them (ci-watch, sf-watch, alert-drain,
# thinktank). Adding a fifth here would introduce a mechanism this stage's
# siblings do not use rather than mirroring them.
if [ "$RUN_MODE" = "phase2-only" ]; then
    # Friday shell-run dry path. The pre-spot DataPhase2 was a lambda:invoke
    # whose Payload carried dry_run.$ = $.data_phase2_dry; the spot states
    # express the same intent through $.preflight_args, which
    # ApplyShellRunDefaults sets to --preflight-only. Forwarding it to
    # weekly_collector.py is a STRONGER guarantee than the old dry_run flag:
    # --preflight-only exits 0 immediately after DataPreflight("phase2") and
    # strictly BEFORE run_weekly(), the sole function in that module that
    # performs any collector fetch or any S3 write, so every fetch/write path
    # is statically unreachable rather than branch-suppressed.
    PHASE2_COLLECTOR_ARGS=""
    if [ "$PREFLIGHT_ONLY" = "1" ]; then
        PHASE2_COLLECTOR_ARGS="--preflight-only"
        echo ""
        echo "═══════════════════════════════════════════════════════════════"
        echo "  PHASE2-ONLY PREFLIGHT-ONLY (boot + phase2 preflight, NO fetch/write)"
        echo "═══════════════════════════════════════════════════════════════"
    fi
    echo ""
    echo "═══════════════════════════════════════════════════════════════"
    echo "  PHASE2-ONLY RUN: alternative data (MorningEnrich/DataPhase1/RAG separate)"
    echo "═══════════════════════════════════════════════════════════════"
    # Printed, not just declared: when this stage times out the first question
    # is which link of the chain fired, and the answer should be in the log
    # rather than reconstructed from three files.
    echo "  Budget chain  : workload ${PHASE2_ONLY_WORKLOAD_TIMEOUT_SECONDS}s"\
         "< watchdog ${MAX_RUNTIME_SECONDS}s"\
         "< SF executionTimeout ${PHASE2_ONLY_EXECUTION_TIMEOUT_SECONDS}s"
    # This cycle's FIRST entry, before the workload writes anything — the
    # same write-once record as spot_data_phase1.sh (alpha-engine-config-I10194
    # §3). Never from a --preflight-only run: it writes nothing and must not
    # open the window.
    if [ "$PREFLIGHT_ONLY" != "1" ]; then
        record_stage_entry DataPhase2 "${EXECUTION_RUN_DATE:-}"
    fi
    run_ssm "phase2-only" "$PHASE2_ONLY_WORKLOAD_TIMEOUT_SECONDS" <<PHASE2_ONLY
set -eo pipefail
${ENV_SOURCE}
# The SF execution name (krepis.ssm_log_capture exports it to this launcher),
# so weekly_collector's completion email knows a rehearsal from a production
# run and does not email the operator from one (emailer.py).
export RUN_TOKEN=$(printf '%q' "${RUN_TOKEN:-}")
cd /home/ec2-user/alpha-engine-data

# Spot-side log capture — same rationale as the rag-only block: SSM caps
# StandardOutputContent at 24KB and this phase logs one line per ticker for
# ~900 tickers, so the inline capture is guaranteed to truncate. The tee'd
# copy lands in S3 on EVERY exit path, including the SIGKILL-free timeout.
LOG_FILE=/tmp/data-phase2.log
exec > >(tee -a "\$LOG_FILE") 2>&1
upload_log() {
    local exit_code=\$?
    local s3_key="health/data_phase2_log/\$(date +%Y-%m-%d)/\$(date +%Y%m%dT%H%M%SZ -u)-exit\${exit_code}.log"
    aws s3 cp "\$LOG_FILE" "s3://${S3_BUCKET}/\$s3_key" --region "\${AWS_REGION:-us-east-1}" 2>/dev/null \\
        && echo "[log-upload] s3://${S3_BUCKET}/\$s3_key" \\
        || echo "[log-upload] WARNING: failed to upload \$LOG_FILE to S3"
}
trap upload_log EXIT

echo "──────────────────────────────────────────────────────────────"
echo "Starting weekly_collector.py --phase 2 at \$(date)"
echo "──────────────────────────────────────────────────────────────"
if ! \$PYTHON_BIN weekly_collector.py --phase 2 ${PHASE2_COLLECTOR_ARGS} 2>&1; then
    echo "ERROR: weekly_collector.py --phase 2 ${PHASE2_COLLECTOR_ARGS} failed." >&2
    exit 1
fi
echo "DataPhase2 complete at \$(date)"
PHASE2_ONLY

    echo ""
    echo "═══════════════════════════════════════════════════════════════"
    echo "  Phase2-only run complete. Instance will be terminated."
    echo "═══════════════════════════════════════════════════════════════"

    if [ "$PREFLIGHT_ONLY" = "1" ]; then
        echo "Preflight-only run — heartbeat deliberately NOT emitted (a preflight is not a completed collection)."
        exit 0
    fi

    aws cloudwatch put-metric-data \
        --namespace "AlphaEngine" \
        --metric-name "Heartbeat" \
        --dimensions "Process=data-phase2" \
        --value 1 --unit "Count" \
        --region "${AWS_REGION:-us-east-1}" 2>/dev/null \
        && echo "Heartbeat emitted: data-phase2" \
        || echo "WARNING: Failed to emit heartbeat for data-phase2 (non-fatal)"

    # ── Per-stage output assertion (config-I7214) ───────────────────────────
    # sf-pipeline-policy.md §2.1: assert THIS stage wrote what it declared, at
    # the boundary where the fact becomes knowable. The stage name is derived
    # from RUN_MODE, not hardcoded at the top of the file: this script serves
    # six modes and only `--phase2-only` is an SF-wired weekly stage, so a
    # file-level constant would file every other mode's run under DataPhase2
    # and attribute a miss to a stage that never ran.
    #
    # Placed after the PREFLIGHT_ONLY early-exit above, so the Friday
    # shell-run — which writes nothing by design — never asserts.
    #
    # OBSERVE MODE: the CLI exits 0 for every verdict. `|| echo ... >&2`
    # rather than `|| true` deliberately — a bare `|| true` would make an
    # unreachable assertion indistinguishable from a covered stage, which is
    # the exact silence this mechanism exists to remove.
    #
    # --run-date is explicit ($EXECUTION_RUN_DATE, not $RUN_DATE): this
    # launcher never receives RUN_DATE at all, and even where RUN_DATE does
    # exist elsewhere in the fleet it is reassigned to the trading day by
    # crucible-backtester's infrastructure/_spot_common.sh — a carrier other
    # code rewrites is exactly the defect alpha-engine-config-I8155 fixes.
    # EXECUTION_RUN_DATE is exported by step_function.json from $.run_date
    # and is never normalized by anything.
    # --window-start is RESOLVED, not taken raw (alpha-engine-config-I10194
    # §3): this stage auto-skips phases an earlier attempt of the same cycle
    # already completed, so on a rerun the raw "$_STAGE_WINDOW_START" starts
    # AFTER this cycle's own output and reads it as a previous week's
    # leftover. The resolver never raises and always prints a window.
    _DATA_PHASE2_WINDOW="$(resolve_stage_window_start DataPhase2 "${EXECUTION_RUN_DATE:-}")"
    "$LIB_PYTHON" -m krepis.stage_coverage assert --stage DataPhase2 --window-start "$_DATA_PHASE2_WINDOW" --run-date "$EXECUTION_RUN_DATE" || echo "WARNING: stage-coverage assertion did not run for DataPhase2 (rc=$?) — observe mode, stage NOT failed (config-I7214)" >&2
    exit 0
fi

# ── Full / data-only / morning-enrich-only / phase1-only run ────────────────
# Each of morning-enrich and phase1+prune is independently gated via the
# DO_MORNING_ENRICH / DO_PHASE1 shell flags derived from RUN_MODE so that
# the Saturday SF can run each preflight-bearing action as its own SF task
# (preflight-task-split 2026-05-16):
#
#   full                — morning-enrich + phase1 + prune + RAG
#   data-only           — morning-enrich + phase1 + prune          (RAG separate)
#   morning-enrich-only — morning-enrich ONLY                      (RAG separate)
#   phase1-only         — phase1 + prune ONLY                      (RAG separate)
#
# MODE_LABEL feeds the spot-side S3 log key + the heartbeat dimension so a
# morning-enrich-only run is not mislabeled "data-phase1".
case "$RUN_MODE" in
    data-only)
        HEADER_LABEL="DATA-ONLY RUN: MorningEnrich + DataPhase1 (RAG runs separately)"
        DO_MORNING_ENRICH=1; DO_PHASE1=1; SKIP_RAG_BLOCK=1
        MODE_LABEL="data-phase1" ;;
    morning-enrich-only)
        HEADER_LABEL="MORNING-ENRICH-ONLY RUN (phase1 + RAG run separately)"
        DO_MORNING_ENRICH=1; DO_PHASE1=0; SKIP_RAG_BLOCK=1
        MODE_LABEL="morning-enrich" ;;
    phase1-only)
        HEADER_LABEL="PHASE1-ONLY RUN (morning-enrich + RAG run separately)"
        DO_MORNING_ENRICH=0; DO_PHASE1=1; SKIP_RAG_BLOCK=1
        MODE_LABEL="data-phase1" ;;
    *)
        HEADER_LABEL="FULL RUN: MorningEnrich + DataPhase1 + RAGIngestion"
        DO_MORNING_ENRICH=1; DO_PHASE1=1; SKIP_RAG_BLOCK=0
        MODE_LABEL="data-phase1" ;;
esac

# ── Data-path preflight-only (Friday shell-run dry path) ────────────────────
# Reuses the DO_MORNING_ENRICH / DO_PHASE1 gates above to decide WHICH
# weekly_collector preflight to run, then runs ONLY the preflight via the
# `weekly_collector.py ... --preflight-only` flag. That flag executes
# DataPreflight(mode).run() (env/secret get_secret resolution, S3 HEAD,
# polygon/FRED auth-reachability probes, ArcticDB connect + libraries-present
# read) then sys.exit(0) BEFORE run_weekly() — run_weekly() is the sole
# function in weekly_collector that does ANY collector fetch or any
# S3/ArcticDB/parquet/config write, so it is statically unreachable here.
# No prune (builders.prune_delisted_tickers writes the prune-audit JSON),
# no RAG, no CloudWatch heartbeat, no S3 log upload — a preflight is not a
# completed workload. Zero external API DATA fetch and zero mutation.
#
# Note on universe-freshness tolerance (ROADMAP owed-item #5): the Friday
# shell-run uses the phase1 / morning_enrich preflight modes. Per
# preflight.py::DataPreflight.run, NEITHER mode runs check_arcticdb_fresh
# — they only do _check_arcticdb_libraries_present (a presence read, not a
# freshness gate). morning_enrich deliberately omits a freshness check
# (it is part of what *makes* ArcticDB fresh); phase1 *populates* ArcticDB.
# So a Friday run that predates Friday's settled polygon aggregate does
# NOT spuriously fail on a Thursday-last-bar: the only freshness gate
# (check_arcticdb_fresh, macro/SPY, 4d) lives in the "daily" mode, which
# the Saturday/Friday data path never selects. No --preflight-only-scoped
# tolerance code is required for the data path; documented here so a
# future mode-mapping change re-audits this invariant.
if [ "$PREFLIGHT_ONLY" = "1" ]; then
    echo ""
    echo "═══════════════════════════════════════════════════════════════"
    echo "  PREFLIGHT-ONLY: $HEADER_LABEL"
    echo "  (boot + preflight + exit 0 — NO collector fetch, NO write)"
    echo "═══════════════════════════════════════════════════════════════"
    run_ssm "preflight-workloads" 900 <<PREFLIGHT_WORKLOADS
set -eo pipefail
${ENV_SOURCE}
cd /home/ec2-user/alpha-engine-data

if [ "${DO_MORNING_ENRICH}" = "1" ]; then
    echo "──────────────────────────────────────────────────────────────"
    echo "weekly_collector.py --morning-enrich --preflight-only at \$(date)"
    echo "──────────────────────────────────────────────────────────────"
    if ! \$PYTHON_BIN weekly_collector.py --morning-enrich --preflight-only 2>&1; then
        echo "ERROR: morning-enrich preflight failed (bootstrap-class breakage caught ~12h before Saturday)." >&2
        exit 1
    fi
fi

if [ "${DO_PHASE1}" = "1" ]; then
    echo ""
    echo "──────────────────────────────────────────────────────────────"
    echo "weekly_collector.py --phase 1 --preflight-only at \$(date)"
    echo "──────────────────────────────────────────────────────────────"
    if ! \$PYTHON_BIN weekly_collector.py --phase 1 --preflight-only 2>&1; then
        echo "ERROR: phase1 preflight failed (bootstrap-class breakage caught ~12h before Saturday)." >&2
        exit 1
    fi
fi

echo ""
echo "Data-path preflight-only OK at \$(date) — NO fetch, NO write."
PREFLIGHT_WORKLOADS

    echo ""
    echo "═══════════════════════════════════════════════════════════════"
    echo "  Preflight-only complete (NO fetch/write). Instance will be terminated."
    echo "═══════════════════════════════════════════════════════════════"
    exit 0
fi

echo ""
echo "═══════════════════════════════════════════════════════════════"
echo "  $HEADER_LABEL"
echo "═══════════════════════════════════════════════════════════════"

run_ssm "workloads" "$MAX_RUNTIME_SECONDS" <<WORKLOADS
set -eo pipefail
${ENV_SOURCE}
cd /home/ec2-user/alpha-engine-data

# ── Spot-side log capture ────────────────────────────────────────────
# SSM get-command-invocation caps StandardOutputContent at 24KB and the
# spot terminates before the dispatcher can fetch logs another way; the
# lib CLI's --output-bucket captures the full inline-cap stdout in
# ${S3_STAGING}/ssm-output/. This block ALSO tees into a per-mode log
# file and uploads to S3 on any exit path (success, hard-fail, signal)
# for back-compat with the pre-2026-05-27 health/<mode>_log/ key layout
# that downstream dashboards read. Origin: 2026-05-03 SF failure where
# the postflight error message was past the SSM truncation cutoff and
# the spot was already gone by the time triage started. The S3 key uses
# the per-mode label (preflight-task-split 2026-05-16) so a
# morning-enrich-only run's log does not land under data_phase1_log/.
MODE_LABEL="${MODE_LABEL}"
LOG_FILE=/tmp/\${MODE_LABEL}.log
exec > >(tee -a "\$LOG_FILE") 2>&1

upload_log() {
    local exit_code=\$?
    local s3_key="health/\${MODE_LABEL//-/_}_log/\$(date +%Y-%m-%d)/\$(date +%Y%m%dT%H%M%SZ -u)-exit\${exit_code}.log"
    aws s3 cp "\$LOG_FILE" "s3://${S3_BUCKET}/\$s3_key" --region "\${AWS_REGION:-us-east-1}" 2>/dev/null \\
        && echo "[log-upload] s3://${S3_BUCKET}/\$s3_key" \\
        || echo "[log-upload] WARNING: failed to upload \$LOG_FILE to S3"
}
trap upload_log EXIT

# ── Morning enrich (Saturday-morning polygon-T+1 fill) ────────────────
# Polygon's grouped-daily aggregate for date T isn't fully settled
# until the next calendar day (T+1). The Friday weekday-SF run
# (Friday ~13:05 PT) collects daily_closes pre-settlement, so Friday's
# row in S3 + ArcticDB may carry stale / partial polygon data.
#
# By the time the Saturday SF kicks off (09:00 UTC = 02:00 AM PT Sat),
# polygon's Friday data IS settled. This step re-fetches Friday's
# daily_closes via polygon (same code path the weekday SF MorningEnrich
# Lambda uses) and re-appends to ArcticDB so all downstream Saturday
# work (Phase 1 prices, RAG, predictor training, backtester) reads
# polygon-authoritative Friday closes.
#
# Order matters: must run BEFORE Phase 1 + builders.prune_delisted_tickers
# so universe-state reflects the corrected Friday data.
#
# DO_MORNING_ENRICH / DO_PHASE1 (set on the dispatcher from RUN_MODE,
# interpolated below) gate each preflight-bearing action independently so
# a phase1 failure in its own SF task never re-runs a completed
# morning-enrich (preflight-task-split 2026-05-16).
if [ "${DO_MORNING_ENRICH}" = "1" ]; then
echo "──────────────────────────────────────────────────────────────"
echo "Starting weekly_collector.py --morning-enrich (Friday polygon-T+1 fill) at \$(date)"
echo "──────────────────────────────────────────────────────────────"
if ! \$PYTHON_BIN weekly_collector.py --morning-enrich 2>&1; then
    echo "ERROR: weekly_collector.py --morning-enrich failed — Friday's polygon-authoritative daily_closes not collected. Aborting so downstream consumers don't read stale data." >&2
    exit 1
fi
echo "MorningEnrich complete at \$(date)"
else
echo "──────────────────────────────────────────────────────────────"
echo "Skipping weekly_collector.py --morning-enrich (runs in separate SF state)"
echo "──────────────────────────────────────────────────────────────"
fi

if [ "${DO_PHASE1}" = "1" ]; then
echo ""
echo "──────────────────────────────────────────────────────────────"
echo "Starting weekly_collector.py --phase 1 at \$(date)"
echo "──────────────────────────────────────────────────────────────"
if ! \$PYTHON_BIN weekly_collector.py --phase 1 2>&1; then
    echo "ERROR: weekly_collector.py --phase 1 failed." >&2
    exit 1
fi
echo "DataPhase1 complete at \$(date)"

echo ""
echo "──────────────────────────────────────────────────────────────"
echo "Starting builders.prune_delisted_tickers at \$(date)"
echo "──────────────────────────────────────────────────────────────"
# Prune delisted tickers from ArcticDB universe. Two-condition guard
# (constituents-absent AND last_date stale) prevents flapping; audit
# JSON is written to s3://alpha-engine-research/builders/prune_audit/.
# Composes with daily_append's missing-from-closes hard-fail (PR #101)
# — closes the loop on legit delistings so the threshold doesn't keep
# getting bumped or symbols manually deleted. Constituents.json was
# just refreshed by Phase 1 above, so this read is fresh.
if ! \$PYTHON_BIN -m builders.prune_delisted_tickers --apply 2>&1; then
    echo "ERROR: prune_delisted_tickers failed." >&2
    exit 1
fi
echo "UniversePrune complete at \$(date)"
else
echo ""
echo "──────────────────────────────────────────────────────────────"
echo "Skipping weekly_collector.py --phase 1 + prune (runs in separate SF state)"
echo "──────────────────────────────────────────────────────────────"
fi

if [ "${SKIP_RAG_BLOCK}" = "1" ]; then
    echo ""
    echo "──────────────────────────────────────────────────────────────"
    echo "data-only mode — skipping RAG ingestion (runs in separate SF state)"
    echo "──────────────────────────────────────────────────────────────"
    exit 0
fi

echo ""
echo "──────────────────────────────────────────────────────────────"
echo "Fetching RAG secrets from SSM at \$(date)"
echo "──────────────────────────────────────────────────────────────"
# Phase 2 SSM migration — RAG secrets come from SSM Parameter Store, NOT
# from the SCP'd .env. Origin: 2026-04-17 Saturday Step Function failure
# where RAG_DATABASE_URL silently truncated at an unquoted & in the .env
# (a Postgres DSN query-param). Bash source on AL2023 spots dropped the
# tail of the value after the shell metachar. SSM stores the value as an
# opaque string — no shell-parse fragility, no cross-instance sync via
# push-secrets.sh needed, and the spot's IAM profile already has
# ssm:GetParameter for parameters under /alpha-engine/*.
for name in VOYAGE_API_KEY FINNHUB_API_KEY EDGAR_IDENTITY RAG_DATABASE_URL; do
    val=\$(aws ssm get-parameter --name /alpha-engine/\$name --with-decryption --query 'Parameter.Value' --output text --region "\${AWS_REGION:-us-east-1}" 2>/dev/null || echo "")
    if [ -z "\$val" ]; then
        echo "ERROR: could not fetch /alpha-engine/\$name from SSM — required for RAG ingestion" >&2
        exit 1
    fi
    export \$name="\$val"
    unset val
done
echo "RAG secrets fetched: VOYAGE_API_KEY, FINNHUB_API_KEY, EDGAR_IDENTITY, RAG_DATABASE_URL"

echo ""
echo "──────────────────────────────────────────────────────────────"
echo "Starting rag/pipelines/run_weekly_ingestion.sh at \$(date)"
echo "──────────────────────────────────────────────────────────────"
if ! bash rag/pipelines/run_weekly_ingestion.sh 2>&1; then
    echo "ERROR: run_weekly_ingestion.sh failed." >&2
    exit 1
fi
echo "RAGIngestion complete at \$(date)"
WORKLOADS

echo ""
echo "═══════════════════════════════════════════════════════════════"
echo "  Weekly data bundle complete. Instance will be terminated."
echo "═══════════════════════════════════════════════════════════════"

# Heartbeat — one metric per sub-workload so CloudWatch alarms can
# distinguish between a missed MorningEnrich, a missed Phase 1, a missed
# prune, and a missed RAG. Per the preflight-task-split (2026-05-16) each
# mode emits only the heartbeats for the actions it actually ran so a
# morning-enrich-only run isn't credited with a data-phase1 heartbeat
# (and vice versa). In data-only / split modes the rag-ingestion
# heartbeat is emitted by the separate RAG-only spot run, so don't
# double-emit here.
case "$RUN_MODE" in
    morning-enrich-only) HEARTBEAT_PROCS=("morning-enrich") ;;
    phase1-only)         HEARTBEAT_PROCS=("data-phase1" "universe-prune") ;;
    data-only)           HEARTBEAT_PROCS=("morning-enrich" "data-phase1" "universe-prune") ;;
    *)                   HEARTBEAT_PROCS=("morning-enrich" "data-phase1" "universe-prune" "rag-ingestion") ;;
esac
for proc in "${HEARTBEAT_PROCS[@]}"; do
    aws cloudwatch put-metric-data \
        --namespace "AlphaEngine" \
        --metric-name "Heartbeat" \
        --dimensions "Process=$proc" \
        --value 1 --unit "Count" \
        --region "${AWS_REGION:-us-east-1}" 2>/dev/null \
        && echo "Heartbeat emitted: $proc" \
        || echo "WARNING: Failed to emit heartbeat for $proc (non-fatal)"
done
