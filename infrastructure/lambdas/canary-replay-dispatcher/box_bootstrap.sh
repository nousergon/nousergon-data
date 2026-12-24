#!/usr/bin/env bash
# box_bootstrap.sh — the canary-replay spot box's own work. Run as root by the
# SSM prelude in index.py (`_bootstrap_command`), from a shallow nousergon-data
# checkout at the bootstrap ref (main by default).
#
# What it does: clone crucible-research at --research-ref and nousergon-data at
# --data-ref, run the replay probes (filing_change_detection in data; the
# held-thesis update and validation-retry probes in research), write ONE
# aggregated completion marker to s3://$CANARY_MARKER_BUCKET/tmp/canary/<token>.json,
# then self-terminate. The marker key is the contract with the dispatcher, the
# canary-replay.yml poller and canary-replay-liveness-probe.
#
# Moved here from alpha-engine-config infrastructure/canary_replay_spot_bootstrap.sh
# (data-collector move, row 17). The helpers it sourced from that repo's
# spot-bootstrap-lib.sh are inlined below; its GitHub App token exchange and
# Claude policy-layer install are dropped (no agent runs on this box, and the
# bare PAT was already the fallback).
#
# The one private-repo read left: crucible-research's agents/prompt_loader.py
# resolves research prompts at "<research-clone>/../alpha-engine-config/...".
# CANARY_PROMPTS_REPO names the repo cloned into that directory, so the prompt
# source moves by changing one env value, not this script.
#
# Usage:
#   box_bootstrap.sh --research-ref <ref> --data-ref <ref> --run-token <token> --mode scheduled|pr
set -uo pipefail

# ── Dead-man failsafe ────────────────────────────────────────────────────────
# Armed before anything that can fail, so a crash before the real watchdog
# still powers the box off. Cancelled by finish() on any clean exit.
CANARY_DEADMAN_SECONDS="${CANARY_DEADMAN_SECONDS:-25200}"
KILL_RECORDER=/usr/local/sbin/canary-replay-record-kill
systemd-run --on-active="${CANARY_DEADMAN_SECONDS}" --unit=canary-replay-deadman-shutdown \
  --description='canary-replay dead-man self-terminate' \
  /bin/sh -c "${KILL_RECORDER} deadman >/dev/null 2>&1; /sbin/shutdown -h now" >/dev/null 2>&1 \
  && echo "[canary-replay-bootstrap] dead-man shutdown armed (${CANARY_DEADMAN_SECONDS}s)" \
  || echo "[canary-replay-bootstrap] WARN: dead-man shutdown could not be armed"

# write_kill_recorder [run-log-file] [run-log-s3-uri] [region]
#   Write $KILL_RECORDER, which every terminating timer invokes with a reason.
#   Its EXIT trap is the shutdown, so the recorder can never strand the box.
write_kill_recorder() {
  local log_file="${1:-}" uri="${2:-}" region="${3:-us-east-1}"
  mkdir -p /usr/local/sbin 2>/dev/null || true
  # shellcheck disable=SC2016  # the recorder expands these at kill time, not now
  {
    echo '#!/bin/sh'
    echo "trap '/sbin/shutdown -h now' EXIT"
    echo 'set +e'
    echo 'KILL_REASON="${1:-unknown}"'
    echo 'logger -t canary-replay-kill "terminating timer fired: reason=${KILL_REASON}"'
    if [ -n "$log_file" ]; then
      # shellcheck disable=SC2028  # the \\n is for the recorder's printf
      echo "printf '[canary-replay] TERMINATED BY TIMER reason=%s at %s\\n' \"\$KILL_REASON\" \"\$(date -u +%FT%TZ)\" >> ${log_file}"
      echo 'sync 2>/dev/null'
      [ -n "$uri" ] && echo "aws s3 cp ${log_file} ${uri} --region ${region} >/dev/null 2>&1"
    fi
    echo 'exit 0'
  } > "$KILL_RECORDER"
  chmod +x "$KILL_RECORDER"
}
write_kill_recorder

RESEARCH_REF="main"; DATA_REF="main"; RUN_TOKEN=""; CANARY_MODE="scheduled"; PYTHON_BIN="python3"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --research-ref) RESEARCH_REF="$2"; shift 2 ;;
    --data-ref) DATA_REF="$2"; shift 2 ;;
    --run-token) RUN_TOKEN="$2"; shift 2 ;;
    --mode) CANARY_MODE="$2"; shift 2 ;;
    *) shift ;;
  esac
done

REGION="${AWS_DEFAULT_REGION:-us-east-1}"
export AWS_DEFAULT_REGION="$REGION"
# Router addressing: context, edge URL and consumer credential name, all
# declared (an undeclared context resolves to a loopback router that is not here).
export KREPIS_EXEC_CONTEXT="${KREPIS_EXEC_CONTEXT:-ec2}"
export KREPIS_LITELLM_PROXY_URL="${KREPIS_LITELLM_PROXY_URL:-https://router.nousergon.ai:8443}"
export KREPIS_ROUTER_CREDENTIAL_SECRET="${KREPIS_ROUTER_CREDENTIAL_SECRET:-ROUTER_CONSUMER_RESEARCH}"
MAX_RUNTIME_SECONDS="${MAX_RUNTIME_SECONDS:-2400}"
MARKER_BUCKET="${CANARY_MARKER_BUCKET:-alpha-engine-research}"
PROMPTS_REPO="${CANARY_PROMPTS_REPO:-nousergon/alpha-engine-config}"
PROMPTS_REF="${CANARY_PROMPTS_REF:-main}"
PROMPTS_PAT_SSM="${CANARY_PROMPTS_PAT_SSM:-/alpha-engine/saturday_sf_watch/github_pat}"
RAG_DATABASE_URL_SSM="${CANARY_RAG_DATABASE_URL_SSM:-/alpha-engine/RAG_DATABASE_URL}"
ROUTER_CONSUMER_SSM="${CANARY_ROUTER_CONSUMER_SSM:-/alpha-engine/ROUTER_CONSUMER_RESEARCH}"

log() { echo "[canary-replay-bootstrap] $*"; }

# ── Off-box run log: captured locally, shipped every 60s and at exit ─────────
CANARY_RUN_LOG_FILE="/var/log/canary-replay-${RUN_TOKEN}.log"
CANARY_RUN_LOG_S3_URI="s3://${MARKER_BUCKET}/overseer/run_logs/canary-replay/$(date -u +%Y/%m/%d)/${RUN_TOKEN}.log"
write_kill_recorder "${CANARY_RUN_LOG_FILE}" "${CANARY_RUN_LOG_S3_URI}" "$REGION"
export CANARY_RUN_LOG_S3_URI
exec > >(tee -a "${CANARY_RUN_LOG_FILE}") 2>&1

# tee behind a process substitution still holds bytes in the pipe when a trap
# runs, so flush before the size check, and say so whenever a ship is skipped.
_flush_run_log() {
  sync 2>/dev/null || true
  local waited=0
  while [ "$waited" -lt 20 ] && [ ! -s "${CANARY_RUN_LOG_FILE}" ]; do
    sleep 0.1
    waited=$((waited + 1))
  done
  sync 2>/dev/null || true
}

_ship_run_log() {
  _flush_run_log
  if [ ! -s "${CANARY_RUN_LOG_FILE}" ]; then
    log "WARN: run-log ship skipped — ${CANARY_RUN_LOG_FILE} still empty after flush"
    return 0
  fi
  local err
  if err="$(aws s3 cp "${CANARY_RUN_LOG_FILE}" "${CANARY_RUN_LOG_S3_URI}" --region "$REGION" 2>&1 >/dev/null)"; then
    log "run log shipped -> ${CANARY_RUN_LOG_S3_URI}"
  else
    log "WARN: run-log ship FAILED -> ${CANARY_RUN_LOG_S3_URI}: ${err}"
  fi
}

_run_log_shipper_loop() {
  while true; do
    sleep 60
    [ -s "${CANARY_RUN_LOG_FILE}" ] || continue
    aws s3 cp "${CANARY_RUN_LOG_FILE}" "${CANARY_RUN_LOG_S3_URI}" --region "$REGION" >/dev/null 2>&1 || true
  done
}
_run_log_shipper_loop &
CANARY_RUN_LOG_SHIPPER_PID=$!
_stop_run_log_shipper() {
  kill "${CANARY_RUN_LOG_SHIPPER_PID}" 2>/dev/null || true
}
trap '_stop_run_log_shipper; _ship_run_log' TERM INT

CANARY_RUN_USER="${CANARY_RUN_USER:-ec2-user}"
WORK_ROOT="${CANARY_WORK_ROOT:-/home/${CANARY_RUN_USER}}"
RUN_USER_HOME="$(getent passwd "$CANARY_RUN_USER" | cut -d: -f6)"
[ -n "$RUN_USER_HOME" ] || RUN_USER_HOME="/home/${CANARY_RUN_USER}"

RESEARCH_DIR="${WORK_ROOT}/alpha-engine-research"
DATA_DIR="${WORK_ROOT}/alpha-engine-data"
# The directory name is what crucible-research's prompt_loader looks for.
PROMPTS_DIR="${WORK_ROOT}/alpha-engine-config"
MARKER_KEY="tmp/canary/${RUN_TOKEN}.json"

# ── Hard-timeout watchdog + guaranteed teardown ──────────────────────────────
systemd-run --on-active="${MAX_RUNTIME_SECONDS}" --unit=canary-replay-watchdog \
  --description='canary-replay spot hard-timeout' "$KILL_RECORDER" budget_exhausted \
  >/dev/null 2>&1 || log "WARN: watchdog arm failed (shutdown_behavior=terminate still applies)"
CANARY_SHUTDOWN_DELAY_SECONDS="${CANARY_SHUTDOWN_DELAY_SECONDS:-60}"

SECRET_ENV_FILE=""
MARKER_WRITTEN=""
finish() {
  rc=$?
  [ -n "$SECRET_ENV_FILE" ] && rm -f "$SECRET_ENV_FILE" 2>/dev/null
  systemctl stop canary-replay-deadman-shutdown.timer >/dev/null 2>&1 || true
  # No marker yet: write a synthetic FAIL one so a poller does not wait out
  # its whole budget for a marker that will never come.
  if [ -z "$MARKER_WRITTEN" ] && [ -n "$RUN_TOKEN" ]; then
    log "no completion marker written — emitting a synthetic FAIL marker (rc=$rc)"
    "$PYTHON_BIN" - "$RUN_TOKEN" "$rc" "$MARKER_BUCKET" <<'PYEOF' || true
import json
import os
import sys
import time

import boto3

run_id, rc, bucket = sys.argv[1], sys.argv[2], sys.argv[3]
payload = {
    "run_id": run_id,
    "overall_status": "FAIL",
    "probes": [],
    "detail": f"bootstrap exited before writing a marker (rc={rc})",
    "finished_at": time.time(),
    "run_log_s3_uri": os.environ.get("CANARY_RUN_LOG_S3_URI", ""),
}
boto3.client("s3").put_object(
    Bucket=bucket,
    Key=f"tmp/canary/{run_id}.json",
    Body=json.dumps(payload).encode(),
    ContentType="application/json",
)
PYEOF
  fi
  _stop_run_log_shipper
  _ship_run_log
  log "exit rc=$rc — scheduling shutdown ${CANARY_SHUTDOWN_DELAY_SECONDS}s from now"
  # Delayed, so the SSM agent reports the command status before power-off.
  systemd-run --on-active="${CANARY_SHUTDOWN_DELAY_SECONDS}" --unit=canary-replay-delayed-shutdown \
    --description='canary-replay delayed self-terminate' /sbin/shutdown -h now \
    >/dev/null 2>&1 || {
      log "WARN: delayed-shutdown scheduling failed — falling back to immediate shutdown"
      shutdown -h now >/dev/null 2>&1 || true
    }
  exit "$rc"
}
trap finish EXIT

git config --global --add safe.directory '*' >/dev/null 2>&1 || true

if [ -z "$RUN_TOKEN" ]; then
  log "FATAL: --run-token is required"
  exit 1
fi

# ── Secrets from SSM (instance profile alpha-engine-canary-replay-executor-profile).
# A denied read and an absent parameter are logged as different findings.
get_secret() {
  local name="$1" err val
  err="$(mktemp)"
  if val="$(aws ssm get-parameter --name "$name" --with-decryption \
      --query 'Parameter.Value' --output text --region "$REGION" 2>"$err")"; then
    rm -f "$err"
    printf '%s' "$val"
    return 0
  fi
  if grep -qi 'AccessDenied' "$err"; then
    log "SSM READ DENIED for ${name} — the instance role lacks ssm:GetParameter on it; the parameter is not necessarily absent."
  elif grep -qi 'ParameterNotFound' "$err"; then
    log "SSM parameter ${name} does not exist."
  else
    log "SSM read of ${name} failed: $(tr '\n' ' ' < "$err" | cut -c1-300)"
  fi
  rm -f "$err"
  return 0
}
PROMPTS_PAT="$(get_secret "$PROMPTS_PAT_SSM")"
RAG_DATABASE_URL="$(get_secret "$RAG_DATABASE_URL_SSM")"
ROUTER_CONSUMER_RESEARCH="$(get_secret "$ROUTER_CONSUMER_SSM")"
for pair in "PROMPTS_PAT:${PROMPTS_PAT_SSM}" "RAG_DATABASE_URL:${RAG_DATABASE_URL_SSM}" "ROUTER_CONSUMER_RESEARCH:${ROUTER_CONSUMER_SSM}"; do
  var="${pair%%:*}"
  if [ -z "${!var}" ]; then
    log "FATAL: ${var} unavailable from SSM (${pair#*:}) — see the classified SSM line above"
    exit 1
  fi
done

# Secrets reach the probes through a 0600 env file the probes source, never
# argv. The PAT is not staged: only this script's prompts clone uses it.
umask 077
SECRET_ENV_FILE="$(mktemp /tmp/canary-secret-env-XXXXXXXX)"
chmod 600 "$SECRET_ENV_FILE"
printf '%s=%s\n' RAG_DATABASE_URL "$(printf %q "$RAG_DATABASE_URL")" >> "$SECRET_ENV_FILE"
printf '%s=%s\n' ROUTER_CONSUMER_RESEARCH "$(printf %q "$ROUTER_CONSUMER_RESEARCH")" >> "$SECRET_ENV_FILE"
chown "$CANARY_RUN_USER" "$SECRET_ENV_FILE" 2>/dev/null || true
unset RAG_DATABASE_URL ROUTER_CONSUMER_RESEARCH

# ── Python runtime ───────────────────────────────────────────────────────────
log "installing python3.12 runtime"
dnf install -y -q python3.12 python3.12-pip python3.12-devel git gcc 2>/dev/null \
  || dnf install -y -q python3 python3-pip python3-devel git gcc
command -v python3.12 >/dev/null 2>&1 && PYTHON_BIN=python3.12 || PYTHON_BIN=python3
log "using $($PYTHON_BIN --version 2>&1)"
# Root's own marker writes (finish() and the aggregation below) need boto3 in
# root's site-packages; the per-repo installs below go to the run user's venvs.
$PYTHON_BIN -m pip install -q boto3 \
  || log "WARN: system-wide boto3 install failed — marker writes below will fail"

# Pull the last exception line out of a probe log, so a probe that dies before
# printing RESULT_JSON= is still diagnosable from the marker alone.
extract_last_exception() {
  "$PYTHON_BIN" - "$1" <<'PYEOF'
import re
import sys

try:
    with open(sys.argv[1], errors="replace") as f:
        lines = f.readlines()
except OSError as exc:
    print(f"probe log unreadable ({exc})")
    sys.exit(0)

# The final line of a traceback is flush-left "SomeException[: message]".
exc_re = re.compile(r"^[A-Za-z_][\w.]*(:\s?.*)?$")
for line in reversed(lines):
    if line.rstrip("\n") == "" or line[:1].isspace():
        continue
    stripped = line.strip()
    if stripped == "Traceback (most recent call last):":
        continue
    if exc_re.match(stripped):
        print(stripped)
        sys.exit(0)

kw_re = re.compile(r"Traceback|Error|Exception")
for line in reversed(lines):
    stripped = line.strip()
    if stripped and kw_re.search(stripped):
        print(stripped)
        sys.exit(0)

print("no exception line found in probe log")
PYEOF
}

# build_fallback_json <log> <rc> <shape>: JSON built by json.dumps, never by
# bash interpolation, so quotes in an exception message cannot corrupt it.
build_fallback_json() {
  local exc_line
  exc_line="$(extract_last_exception "$1")"
  "$PYTHON_BIN" - "$2" "$exc_line" "$3" <<'PYEOF'
import json
import sys

rc, exc_line, shape = sys.argv[1:4]
print(shape.format(detail=json.dumps(f"no RESULT_JSON line — rc={rc} — {exc_line}")))
PYEOF
}

# ── Clones ───────────────────────────────────────────────────────────────────
# clone_ref <url> <ref> <dest>: the ref when it exists, else the default branch.
clone_ref() {
  local url="$1" ref="$2" dest="$3"
  rm -rf "$dest"
  if git clone -q --depth 1 -b "$ref" "$url" "$dest" 2>/dev/null; then
    log "cloned ${url##*/}@${ref}"
  else
    git clone -q --depth 1 "$url" "$dest" || return 1
    log "no branch '${ref}' in ${url##*/} — cloned the default branch instead"
  fi
}

log "cloning crucible-research@${RESEARCH_REF}, nousergon-data@${DATA_REF}, prompts from ${PROMPTS_REPO}@${PROMPTS_REF}"
clone_ref "https://github.com/nousergon/crucible-research.git" "$RESEARCH_REF" "$RESEARCH_DIR" \
  || { log "FATAL: crucible-research clone failed"; exit 1; }
clone_ref "https://github.com/nousergon/nousergon-data.git" "$DATA_REF" "$DATA_DIR" \
  || { log "FATAL: nousergon-data clone failed"; exit 1; }
clone_ref "https://x-access-token:${PROMPTS_PAT}@github.com/${PROMPTS_REPO}.git" "$PROMPTS_REF" "$PROMPTS_DIR" \
  || { log "FATAL: prompts clone (${PROMPTS_REPO}) failed"; exit 1; }
# Keep the PAT out of a checkout the probes' user can read.
git -C "$PROMPTS_DIR" remote set-url origin "https://github.com/${PROMPTS_REPO}.git"
unset PROMPTS_PAT

chown -R "${CANARY_RUN_USER}:${CANARY_RUN_USER}" "$RESEARCH_DIR" "$DATA_DIR" "$PROMPTS_DIR" 2>/dev/null \
  || log "WARN: chown to ${CANARY_RUN_USER} failed"

run_as() {
  runuser -u "$CANARY_RUN_USER" -- /usr/bin/env \
    HOME="$RUN_USER_HOME" \
    PATH="/usr/local/bin:/usr/bin:/bin" \
    AWS_DEFAULT_REGION="$REGION" \
    "$@"
}

# ── One venv per repo ────────────────────────────────────────────────────────
# The two repos pin krepis differently; one shared site-packages silently
# downgrades on the second install, so each probe runs under its own repo's venv.
RESEARCH_VENV="${WORK_ROOT}/venv-research"
DATA_VENV="${WORK_ROOT}/venv-data"
RESEARCH_PY="${RESEARCH_VENV}/bin/python"
DATA_PY="${DATA_VENV}/bin/python"

log "creating isolated venvs (research + data)"
run_as "$PYTHON_BIN" -m venv "$RESEARCH_VENV" || { log "FATAL: research venv creation failed"; exit 1; }
run_as "$PYTHON_BIN" -m venv "$DATA_VENV" || { log "FATAL: data venv creation failed"; exit 1; }

log "installing research dependencies (isolated)"
run_as "$RESEARCH_PY" -m pip install --upgrade pip -q
run_as "$RESEARCH_PY" -m pip install -q -r "${RESEARCH_DIR}/requirements.txt" \
  || { log "FATAL: research pip install failed"; exit 1; }

log "installing data dependencies (isolated)"
run_as "$DATA_PY" -m pip install --upgrade pip -q
run_as "$DATA_PY" -m pip install -q -r "${DATA_DIR}/requirements.txt" \
  || { log "FATAL: data pip install failed"; exit 1; }

# No numpy<2 override: pyarrow >=26 refuses NumPy 1.x. This file is a surface
# in constraints/pyarrow-numpy.toml.

run_as "$RESEARCH_PY" -c 'from krepis.router import resolve_group_spec' \
  || { log "FATAL: research venv cannot import krepis.router.resolve_group_spec — the isolation did not take"; exit 1; }

# run_probe <log> <cmd>: run as the run user with the secret env file sourced.
run_probe() {
  local probe_log="$1" cmd="$2"
  runuser -u "$CANARY_RUN_USER" -- /usr/bin/env \
    HOME="$RUN_USER_HOME" \
    PATH="/usr/local/bin:/usr/bin:/bin" \
    AWS_DEFAULT_REGION="$REGION" \
    SECRET_ENV_FILE="$SECRET_ENV_FILE" \
    bash -c 'set -a; . "$SECRET_ENV_FILE"; set +a; exec bash -c "$@"' bash "$cmd" \
    > "$probe_log" 2>&1
}

# ── Probe 1 (data): filing_change_detection on a ticker sample ───────────────
# A canary proves the DB->S3 code path; a full-corpus read replays production
# egress, so a data_ref without --sample-tickers is refused.
CANARY_SAMPLE_TICKERS="${CANARY_SAMPLE_TICKERS:-5}"
DATA_PROBE_HELP="$(run_as bash -c "cd '${DATA_DIR}' && '${DATA_PY}' -m rag.pipelines.filing_change_detection --help" 2>/dev/null)"
if ! grep -q -- '--sample-tickers' <<<"$DATA_PROBE_HELP"; then
  log "FATAL: data_ref predates --sample-tickers — refusing a full-corpus read. Rebase the branch onto current main."
  exit 1
fi
SAMPLE_ARGS="--sample-tickers ${CANARY_SAMPLE_TICKERS}"
log "running probe 1: filing_change_detection (data repo, ${SAMPLE_ARGS})"
DATA_PROBE_LOG="/tmp/canary_data_probe.log"
run_probe "$DATA_PROBE_LOG" \
  "cd '${DATA_DIR}' && '${DATA_PY}' -m rag.pipelines.filing_change_detection --output-s3 --key-prefix 'canary/${RUN_TOKEN}/' --bucket '${MARKER_BUCKET}' ${SAMPLE_ARGS}"
DATA_PROBE_RC=$?
DATA_RESULT_JSON="$(grep -o 'RESULT_JSON=.*' "$DATA_PROBE_LOG" | tail -1 | sed 's/^RESULT_JSON=//')"
if [ -z "$DATA_RESULT_JSON" ]; then
  DATA_RESULT_JSON="$(build_fallback_json "$DATA_PROBE_LOG" "$DATA_PROBE_RC" '{{"status":"FAIL","detail":{detail}}}')"
fi
log "probe 1 rc=${DATA_PROBE_RC} result=${DATA_RESULT_JSON}"
echo "$DATA_RESULT_JSON" > /tmp/canary_data_result.json
aws s3 cp "$DATA_PROBE_LOG" "s3://${MARKER_BUCKET}/tmp/canary/${RUN_TOKEN}-data.log" --region "$REGION" --quiet \
  || log "WARN: failed to upload data probe log to S3 (non-fatal)"

# ── Probes 2+3 (research): held-thesis update + validation-retry ─────────────
log "running probes 2+3: canary_replay (research repo)"
RESEARCH_PROBE_LOG="/tmp/canary_research_probe.log"
run_probe "$RESEARCH_PROBE_LOG" \
  "cd '${RESEARCH_DIR}' && '${RESEARCH_PY}' -m agents.canary_replay --run-id '${RUN_TOKEN}'"
RESEARCH_PROBE_RC=$?
RESEARCH_RESULT_JSON="$(grep -o 'RESULT_JSON=.*' "$RESEARCH_PROBE_LOG" | tail -1 | sed 's/^RESULT_JSON=//')"
if [ -z "$RESEARCH_RESULT_JSON" ]; then
  RESEARCH_RESULT_JSON="$(build_fallback_json "$RESEARCH_PROBE_LOG" "$RESEARCH_PROBE_RC" '{{"overall_status":"FAIL","probes":[],"detail":{detail}}}')"
fi
log "probes 2+3 rc=${RESEARCH_PROBE_RC}"
echo "$RESEARCH_RESULT_JSON" > /tmp/canary_research_result.json
aws s3 cp "$RESEARCH_PROBE_LOG" "s3://${MARKER_BUCKET}/tmp/canary/${RUN_TOKEN}-research.log" --region "$REGION" --quiet \
  || log "WARN: failed to upload research probe log to S3 (non-fatal)"

# ── Aggregate + upload the single completion marker both trigger paths poll ─
log "writing aggregated completion marker to s3://${MARKER_BUCKET}/${MARKER_KEY}"
"$PYTHON_BIN" - "$RUN_TOKEN" "$RESEARCH_REF" "$DATA_REF" "$CANARY_MODE" "$DATA_PROBE_RC" "$RESEARCH_PROBE_RC" \
  /tmp/canary_data_result.json /tmp/canary_research_result.json "$MARKER_BUCKET" <<'PYEOF'
import json
import os
import sys
import time

import boto3

run_id, research_ref, data_ref, mode, data_rc, research_rc, data_path, research_path, bucket = sys.argv[1:10]

with open(data_path) as f:
    data_result = json.load(f)
with open(research_path) as f:
    research_result = json.load(f)

filing_probe = {
    "name": "filing_change_detection",
    "status": data_result.get("status", "FAIL") if int(data_rc) == 0 else "FAIL",
    "detail": json.dumps(data_result),
    "duration_s": None,
}
probes = [filing_probe] + research_result.get("probes", [])
overall = (
    "PASS"
    if int(data_rc) == 0 and int(research_rc) == 0 and all(p.get("status") == "PASS" for p in probes)
    else "FAIL"
)

payload = {
    "run_id": run_id,
    "finished_at": time.time(),
    "research_ref": research_ref,
    "data_ref": data_ref,
    "mode": mode,
    "synthetic_run_date": research_result.get("synthetic_run_date"),
    "held_tickers_probed": research_result.get("held_tickers_probed", []),
    "probes": probes,
    "overall_status": overall,
    "run_log_s3_uri": os.environ.get("CANARY_RUN_LOG_S3_URI", ""),
}
boto3.client("s3").put_object(
    Bucket=bucket,
    Key=f"tmp/canary/{run_id}.json",
    Body=json.dumps(payload, default=str).encode(),
    ContentType="application/json",
)
print(f"OVERALL_STATUS={payload['overall_status']}")
PYEOF
AGGREGATE_RC=$?

if [ "$AGGREGATE_RC" -eq 0 ]; then
  MARKER_WRITTEN=1
else
  log "WARN: marker aggregation failed (rc=${AGGREGATE_RC}) — finish() will emit a synthetic FAIL marker"
fi

if [ "$DATA_PROBE_RC" -ne 0 ] || [ "$RESEARCH_PROBE_RC" -ne 0 ] || [ "$AGGREGATE_RC" -ne 0 ]; then
  exit 1
fi
exit 0
