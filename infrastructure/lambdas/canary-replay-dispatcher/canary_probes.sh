#!/usr/bin/env bash
# canary_probes.sh — the canary-replay box's workload, run as the run user.
#
# The box itself (dead-man, SSM-liveness watchdog, hard timeout, python3.12,
# run-log capture and shipping, SSM secrets, the privilege drop, the delayed
# self-terminate and the synthetic FAIL marker on a failed run) is rendered
# by krepis.spot_bootstrap from the spec in index.py (`_bootstrap_spec`).
# This script is only the probe.
#
# What it does: clone nousergon-data at --data-ref, run the
# filing_change_detection replay probe, and write ONE completion marker to
# s3://$CANARY_MARKER_BUCKET/tmp/canary/<token>.json.
# That key is the contract with the dispatcher, the canary-replay.yml poller
# and canary-replay-liveness-probe.
#
# Moved from alpha-engine-config infrastructure/canary_replay_spot_bootstrap.sh
# (data-collector move, row 17).
#
# An older dispatcher still passes --research-ref; the catch-all below skips
# the flag and then its value.
#
# Environment (set by the privilege drop in index.py): CANARY_MARKER_BUCKET,
# CANARY_WORK_ROOT, CANARY_MARKER_SENTINEL, AWS_DEFAULT_REGION,
# CANARY_RUN_LOG_S3_URI, and the secret RAG_DATABASE_URL (sourced from the
# 0600 env file).
#
# Usage:
#   canary_probes.sh --data-ref <ref> --run-token <token> --mode scheduled|pr
set -uo pipefail

DATA_REF="main"; RUN_TOKEN=""; CANARY_MODE="scheduled"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --data-ref) DATA_REF="$2"; shift 2 ;;
    --run-token) RUN_TOKEN="$2"; shift 2 ;;
    --mode) CANARY_MODE="$2"; shift 2 ;;
    *) shift ;;
  esac
done

log() { echo "[canary-replay-probes] $*"; }

if [ -z "$RUN_TOKEN" ]; then
  log "FATAL: --run-token is required"
  exit 1
fi
MARKER_BUCKET="${CANARY_MARKER_BUCKET:?CANARY_MARKER_BUCKET is required (set by the dispatcher)}"
WORK_ROOT="${CANARY_WORK_ROOT:?CANARY_WORK_ROOT is required (set by the dispatcher)}"
REGION="${AWS_DEFAULT_REGION:-us-east-1}"
# The renderer installed and asserted python3.12; resolve it strictly.
PYTHON_BIN="$(command -v python3.12)" || { log "FATAL: python3.12 not on PATH"; exit 1; }

DATA_DIR="${WORK_ROOT}/nousergon-data-probe"
MARKER_KEY="tmp/canary/${RUN_TOKEN}.json"
MARKER_SENTINEL="${CANARY_MARKER_SENTINEL:?CANARY_MARKER_SENTINEL is required (set by the dispatcher)}"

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

# clone_ref <url> <ref> <dest>: the ref when it exists, else the default branch.
# The repo is public; no credential is used.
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

log "cloning nousergon-data@${DATA_REF}"
clone_ref "https://github.com/nousergon/nousergon-data.git" "$DATA_REF" "$DATA_DIR" \
  || { log "FATAL: nousergon-data clone failed"; exit 1; }

DATA_PY="${WORK_ROOT}/venv-data/bin/python"
log "creating the data venv"
"$PYTHON_BIN" -m venv "${WORK_ROOT}/venv-data" || { log "FATAL: data venv creation failed"; exit 1; }
log "installing data dependencies"
"$DATA_PY" -m pip install --upgrade pip -q
"$DATA_PY" -m pip install -q -r "${DATA_DIR}/requirements.txt" \
  || { log "FATAL: data pip install failed"; exit 1; }

# No numpy<2 override: pyarrow >=26 refuses NumPy 1.x. This file is a surface
# in constraints/pyarrow-numpy.toml.

# ── The probe: filing_change_detection on a ticker sample ────────────────────
# A canary proves the DB->S3 code path; a full-corpus read replays production
# egress, so a data_ref without --sample-tickers is refused.
CANARY_SAMPLE_TICKERS="${CANARY_SAMPLE_TICKERS:-5}"
DATA_PROBE_HELP="$(cd "$DATA_DIR" && "$DATA_PY" -m rag.pipelines.filing_change_detection --help 2>/dev/null)"
if ! grep -q -- '--sample-tickers' <<<"$DATA_PROBE_HELP"; then
  log "FATAL: data_ref predates --sample-tickers — refusing a full-corpus read. Rebase the branch onto current main."
  exit 1
fi
log "running probe: filing_change_detection (data repo, --sample-tickers ${CANARY_SAMPLE_TICKERS})"
DATA_PROBE_LOG="${WORK_ROOT}/canary_data_probe.log"
(cd "$DATA_DIR" && "$DATA_PY" -m rag.pipelines.filing_change_detection --output-s3 \
   --key-prefix "canary/${RUN_TOKEN}/" --bucket "$MARKER_BUCKET" \
   --sample-tickers "$CANARY_SAMPLE_TICKERS") > "$DATA_PROBE_LOG" 2>&1
DATA_PROBE_RC=$?
DATA_RESULT_JSON="$(grep -o 'RESULT_JSON=.*' "$DATA_PROBE_LOG" | tail -1 | sed 's/^RESULT_JSON=//')"
if [ -z "$DATA_RESULT_JSON" ]; then
  DATA_RESULT_JSON="$(build_fallback_json "$DATA_PROBE_LOG" "$DATA_PROBE_RC" '{{"status":"FAIL","detail":{detail}}}')"
fi
log "probe rc=${DATA_PROBE_RC} result=${DATA_RESULT_JSON}"
echo "$DATA_RESULT_JSON" > "${WORK_ROOT}/canary_data_result.json"
aws s3 cp "$DATA_PROBE_LOG" "s3://${MARKER_BUCKET}/tmp/canary/${RUN_TOKEN}-data.log" --region "$REGION" --quiet \
  || log "WARN: failed to upload data probe log to S3 (non-fatal)"

# ── Upload the single completion marker both trigger paths poll ───────────
# Written with the data venv's boto3. If this fails, the bootstrap's finish
# hook writes a synthetic FAIL marker instead.
log "writing the completion marker to s3://${MARKER_BUCKET}/${MARKER_KEY}"
"$DATA_PY" - "$RUN_TOKEN" "$DATA_REF" "$CANARY_MODE" "$DATA_PROBE_RC" \
  "${WORK_ROOT}/canary_data_result.json" "$MARKER_BUCKET" <<'PYEOF'
import json
import os
import sys
import time

import boto3

run_id, data_ref, mode, data_rc, data_path, bucket = sys.argv[1:7]

with open(data_path) as f:
    data_result = json.load(f)

filing_probe = {
    "name": "filing_change_detection",
    "status": data_result.get("status", "FAIL") if int(data_rc) == 0 else "FAIL",
    "detail": json.dumps(data_result),
    "duration_s": None,
}
overall = "PASS" if filing_probe["status"] == "PASS" else "FAIL"

payload = {
    "run_id": run_id,
    "finished_at": time.time(),
    "data_ref": data_ref,
    "mode": mode,
    "probes": [filing_probe],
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
MARKER_RC=$?
if [ "$MARKER_RC" -eq 0 ]; then
  # Tells the bootstrap's finish/kill hooks this run's verdict is in S3.
  touch "$MARKER_SENTINEL"
else
  log "WARN: marker upload failed (rc=${MARKER_RC})"
fi

if [ "$DATA_PROBE_RC" -ne 0 ] || [ "$MARKER_RC" -ne 0 ]; then
  exit 1
fi
exit 0
