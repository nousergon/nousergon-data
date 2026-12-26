#!/usr/bin/env bash
# deploy.sh — Create or update the alpha-engine-crypto-balances Lambda and wire its
# EventBridge Scheduler rule, once per trading day after the close (metron-ops#111;
# daily since alpha-engine-config-I11812, R2 (a) — it was rate(15 minutes)).
#
# The Lambda runs collectors/crypto_balances.collect() around the clock: reads Metron's
# published wallet addresses, fetches BTC/ETH balances + prices, writes crypto/holdings.json.
# A Lambda (not a systemd timer on the trading box) because crypto is 24/7 and the trading
# box stops after EOD. EventBridge-Scheduler conventions mirror the sibling
# scheduled-groom-dispatcher (scheduler.amazonaws.com role, single-target blast radius).
#
# Managed OUTSIDE CloudFormation — operator-deployed. Merging the PR has ZERO live effect
# until an operator runs this with --bootstrap.
#
# Usage:
#   bash .../crypto-balances/deploy.sh             # update code only
#   bash .../crypto-balances/deploy.sh --bootstrap # first-time create + wire EventBridge Scheduler
#   bash .../crypto-balances/deploy.sh --apply-iam # re-apply iam-policy.json only (no bootstrap side effects, config#2825)
#   bash .../crypto-balances/deploy.sh --dry-run   # show actions, do not apply
#   bash .../crypto-balances/deploy.sh --smoke     # invoke once (⚠ writes a REAL crypto/holdings.json)

set -euo pipefail

# alpha-engine-config-I6619: --state must come from the automation-pause
# manifest, not from the API default (ENABLED). See infrastructure/lambdas/_shared/pause.sh.
# shellcheck source=infrastructure/lambdas/_shared/pause.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../_shared/pause.sh"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../_shared/apply_iam_policy.sh"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"
FUNCTION_NAME="alpha-engine-crypto-balances"
ROLE_NAME="alpha-engine-crypto-balances-role"
POLICY_NAME="alpha-engine-crypto-balances-policy"
SCHED_ROLE_NAME="alpha-engine-crypto-balances-scheduler-role"
SCHED_POLICY_NAME="invoke-crypto-balances"
SCHED_NAME="alpha-engine-crypto-balances-15min"
# Once per trading day, 22:30 UTC (R2 (a), alpha-engine-config-I11812). The
# name keeps its historical `-15min` suffix: renaming a schedule is a delete +
# create, and the name is referenced by automation_pause.json and D38's
# descriptor. UTC: no ScheduleExpressionTimezone is passed.
SCHED_CRON="cron(30 22 ? * MON-FRI *)"
REGION="${AWS_REGION:-us-east-1}"
# shellcheck source=infrastructure/lambdas/_shared/account_id.sh
source "${SCRIPT_DIR}/../_shared/account_id.sh"
ACCOUNT_ID="$(resolve_account_id)"

FN_ARN="arn:aws:lambda:${REGION}:${ACCOUNT_ID}:function:${FUNCTION_NAME}"
SCHED_ROLE_ARN="arn:aws:iam::${ACCOUNT_ID}:role/${SCHED_ROLE_NAME}"

# DRY_RUN honors an ambient env var (true/1/yes) as well as the --dry-run
# flag below, so DRY_RUN=1/true from a caller's shell actually no-ops
# instead of silently running the real deploy path (alpha-engine-config-
# I2752 incident, 2026-07-16: an operator assumed DRY_RUN=<env var> worked
# here, matching other tools' convention, and triggered a real deploy).
case "${DRY_RUN:-false}" in
  true|1|yes|TRUE|YES) DRY_RUN=true ;;
  *) DRY_RUN=false ;;
esac
BOOTSTRAP=false
APPLY_IAM=false
SMOKE=false
for arg in "$@"; do
  case "$arg" in
    --dry-run) DRY_RUN=true ;;
    --bootstrap) BOOTSTRAP=true ;;
    --apply-iam) APPLY_IAM=true ;;
    --smoke) SMOKE=true ;;
    -h|--help) sed -n '2,/^$/p' "$0"; exit 0 ;;
  esac
done

# shellcheck source=infrastructure/lambdas/_shared/deploy_run.sh
source "${SCRIPT_DIR}/../_shared/deploy_run.sh"

# ----- 0. Validate handler + run unit tests ----------------------------------

python3 -c "import ast; ast.parse(open('${SCRIPT_DIR}/index.py').read()); print('index.py syntax OK')"

# ----- Preflight handler unit tests (shared gate — config#2381) -------------
# Delegates to the one _shared/run_handler_tests.sh so this gate can never
# re-drift into the naive no-install `python3 -m pytest` form (config#2295).
source "${SCRIPT_DIR}/../_shared/run_handler_tests.sh"
# index.py now imports run_units -> nousergon_lib.run_manifest
# (the D38 run record, alpha-engine-config-I10810), and the tests do a real
# `import index`, so the pin has to be installed rather than stubbed. The repo
# root joins the path for the three vendored root modules.
NOUSERGON_LIB_REQ="$(requirement_pin "${SCRIPT_DIR}/requirements.txt" nousergon-lib)"
HANDLER_TEST_PYTHONPATH="${REPO_ROOT}:${REPO_ROOT}/collectors" \
  run_handler_tests "${SCRIPT_DIR}" boto3 "${NOUSERGON_LIB_REQ}"

# ----- 1. Package: deps (embit) + vendor the handler + collector + zip -------
# embit is pure-Python-capable + ships a prebuilt linux_x86_64 libsecp256k1, so `pip install
# -t` on any host yields a Lambda-safe package (no platform-wheel selection). The collector is
# vendored flat (it has no intra-repo imports); boto3 comes from the runtime.

PKG=$(mktemp -d)
trap "rm -rf '$PKG'" EXIT

echo "Installing deps into ${PKG} (pip install -t)..."
python3 -m pip install --quiet --target "${PKG}" --upgrade -r "${SCRIPT_DIR}/requirements.txt"

# nousergon-lib drags boto3/botocore/s3transfer in as declared dependencies. The
# python3.12 runtime ALREADY provides all three, so shipping them costs 26 MB
# unzipped / 16 MB zipped for nothing — the same reasoning requirements.txt has
# always applied to boto3. Measured 2026-09-14: 42 MB -> 16 MB unzipped,
# 21.8 MB -> 5.5 MB zipped. Nothing in the package imports a botocore internal.
rm -rf "${PKG}"/boto3 "${PKG}"/botocore "${PKG}"/s3transfer \
       "${PKG}"/boto3-*.dist-info "${PKG}"/botocore-*.dist-info "${PKG}"/s3transfer-*.dist-info

cp "${SCRIPT_DIR}/index.py" "${PKG}/index.py"
cp "${REPO_ROOT}/collectors/crypto_balances.py" "${PKG}/crypto_balances.py"
# The run-manifest chokepoint (alpha-engine-config-I10810) and the two repo-root
# modules it needs. Vendored flat, same as the collector: one implementation of
# the record idiom across the timers, the workflows and this handler.
cp "${REPO_ROOT}/run_units.py" "${PKG}/run_units.py"
cp "${REPO_ROOT}/dates.py" "${PKG}/dates.py"
# run_units.record_pit_stamps files the point-in-time stamp on every output the
# run records (alpha-engine-config-I10782) and imports `contracts.pit` to do it.
# Both files import only the standard library at module load; the rest of the
# `contracts` package is not needed here and is not shipped.
mkdir -p "${PKG}/contracts"
cp "${REPO_ROOT}/contracts/__init__.py" "${PKG}/contracts/__init__.py"
cp "${REPO_ROOT}/contracts/pit.py" "${PKG}/contracts/pit.py"

# The sha of the tree this package was built from. A Lambda has no git checkout,
# so `run_manifest.resolve_code_sha()` cannot measure one — and a sha carried in
# the ARTIFACT is the stronger answer anyway: it names the code actually
# deployed. Without it the handler still collects, logs an ERROR, and writes NO
# manifest (index.py::_deployed_code_sha) — visible as a missing D38 run record.
BUILD_SHA="$(git -C "${REPO_ROOT}" rev-parse HEAD)"
if ! printf '%s' "${BUILD_SHA}" | grep -Eq '^[0-9a-f]{40}$'; then
  echo "ERROR: git rev-parse HEAD in ${REPO_ROOT} did not return a 40-char sha (got '${BUILD_SHA}'). A manifest cannot record a value nobody measured." >&2
  exit 1
fi
printf '%s' "${BUILD_SHA}" > "${PKG}/code_sha.txt"
echo "Packaged code_sha: ${BUILD_SHA}"

ZIP="${PKG}/function.zip"
(cd "${PKG}" && zip -qr "function.zip" . -x "function.zip")
echo "Packaged ${ZIP} ($(wc -c < "${ZIP}") bytes)"

# ----- 2. Bootstrap (first-time only) ---------------------------------------

# ----- Apply IAM only (config#2825, no bootstrap side effects) -------------
if $APPLY_IAM; then
  echo "Applying IAM (role=${ROLE_NAME}, policy=${POLICY_NAME})..."
  TRUST_POLICY='{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"lambda.amazonaws.com"},"Action":"sts:AssumeRole"}]}'
  apply_iam_policy "${ROLE_NAME}" "${POLICY_NAME}" "${SCRIPT_DIR}/iam-policy.json" "${TRUST_POLICY}"
  echo "  ✓ IAM applied. Nothing else was touched — no code, no env, no alarms."
  exit 0
fi

if $BOOTSTRAP; then
  echo "Bootstrapping ${FUNCTION_NAME}..."

  # --- 2a. Lambda execution role + inline least-privilege policy ---
  TRUST_POLICY='{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"lambda.amazonaws.com"},"Action":"sts:AssumeRole"}]}'
  if ! aws iam get-role --role-name "${ROLE_NAME}" --query 'Role.RoleName' --output text >/dev/null 2>&1; then
    echo "  Creating IAM role: ${ROLE_NAME}"
    run aws iam create-role --role-name "${ROLE_NAME}" \
      --assume-role-policy-document "${TRUST_POLICY}" \
      --query 'Role.RoleName' --output text
  else
    echo "  IAM role exists: ${ROLE_NAME}"
  fi

  echo "  Applying inline policy: ${POLICY_NAME}"
  run aws iam put-role-policy --role-name "${ROLE_NAME}" \
    --policy-name "${POLICY_NAME}" \
    --policy-document "file://${SCRIPT_DIR}/iam-policy.json"

  if ! $DRY_RUN; then echo "  Waiting 10s for IAM role propagation..."; sleep 10; fi

  # --- 2b. Lambda function ---
  ROLE_ARN="arn:aws:iam::${ACCOUNT_ID}:role/${ROLE_NAME}"
  if ! aws lambda get-function --function-name "${FUNCTION_NAME}" --query 'Configuration.FunctionName' --output text >/dev/null 2>&1; then
    echo "  Creating Lambda: ${FUNCTION_NAME}"
    run aws lambda create-function --function-name "${FUNCTION_NAME}" \
      --runtime python3.12 --role "${ROLE_ARN}" --handler index.handler \
      --zip-file "fileb://${ZIP}" --timeout 120 --memory-size 256 \
      --environment 'Variables={LOG_LEVEL=INFO,CRYPTO_BALANCES_ENABLED=true,MARKET_DATA_BUCKET=alpha-engine-research}' \
      --region "${REGION}" --query 'FunctionArn' --output text
  else
    echo "  Lambda exists, code will be updated in step 3"
  fi

  # --- 2c. EventBridge Scheduler execution role (invoke this Lambda only) ---
  SCHED_TRUST='{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"scheduler.amazonaws.com"},"Action":"sts:AssumeRole"}]}'
  if ! aws iam get-role --role-name "${SCHED_ROLE_NAME}" --query 'Role.RoleName' --output text >/dev/null 2>&1; then
    echo "  Creating Scheduler execution role: ${SCHED_ROLE_NAME}"
    run aws iam create-role --role-name "${SCHED_ROLE_NAME}" \
      --assume-role-policy-document "${SCHED_TRUST}" \
      --description "EventBridge Scheduler role: invoke ${FUNCTION_NAME} on its schedule" \
      --query 'Role.RoleName' --output text
  else
    echo "  Scheduler execution role exists: ${SCHED_ROLE_NAME}"
  fi
  SCHED_INVOKE_POLICY="{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":[\"lambda:InvokeFunction\"],\"Resource\":\"${FN_ARN}\"}]}"
  echo "  Applying Scheduler invoke policy: ${SCHED_POLICY_NAME}"
  run aws iam put-role-policy --role-name "${SCHED_ROLE_NAME}" \
    --policy-name "${SCHED_POLICY_NAME}" --policy-document "${SCHED_INVOKE_POLICY}"

  if ! $DRY_RUN; then echo "  Waiting 10s for Scheduler role propagation..."; sleep 10; fi

  # --- 2d. The EventBridge Scheduler rule (SCHED_CRON) ---
  TARGET="{\"Arn\":\"${FN_ARN}\",\"RoleArn\":\"${SCHED_ROLE_ARN}\",\"Input\":\"{}\"}"
  if aws scheduler get-schedule --name "${SCHED_NAME}" --region "${REGION}" --query 'Name' --output text >/dev/null 2>&1; then
    echo "  Updating Scheduler rule: ${SCHED_NAME} → ${SCHED_CRON}"
    run aws scheduler update-schedule --name "${SCHED_NAME}" --state "$(pause_state "${SCHED_NAME}")" \
      --schedule-expression "${SCHED_CRON}" --flexible-time-window '{"Mode":"OFF"}' \
      --target "${TARGET}" --region "${REGION}" --query 'ScheduleArn' --output text
  else
    echo "  Creating Scheduler rule: ${SCHED_NAME} → ${SCHED_CRON}"
    run aws scheduler create-schedule --name "${SCHED_NAME}" --state "$(pause_state "${SCHED_NAME}")" \
      --schedule-expression "${SCHED_CRON}" --flexible-time-window '{"Mode":"OFF"}' \
      --target "${TARGET}" --region "${REGION}" --query 'ScheduleArn' --output text
  fi
  if ! $DRY_RUN; then
    aws scheduler get-schedule --name "${SCHED_NAME}" --region "${REGION}" --query 'Name' --output text >/dev/null \
      || { echo "ERROR: Scheduler rule ${SCHED_NAME} not found after create/update" >&2; exit 1; }
  fi
fi

# ----- 3. Update function code (idempotent) ---------------------------------

echo "Updating Lambda function code: ${FUNCTION_NAME}"
run aws lambda update-function-code --function-name "${FUNCTION_NAME}" \
  --zip-file "fileb://${ZIP}" --region "${REGION}" --query 'LastUpdateStatus' --output text

if ! $DRY_RUN; then
  aws lambda wait function-updated --function-name "${FUNCTION_NAME}" --region "${REGION}"
fi

verify_code_deployed "${FUNCTION_NAME}" "${REGION}" "${ZIP}"

# Ensure the runtime config matches (idempotent) — the BTC all-script-types xpub scan + ETH
# token enumeration need headroom beyond the original 60s.
echo "Ensuring timeout/memory: 120s / 256MB"
run aws lambda update-function-configuration --function-name "${FUNCTION_NAME}" \
  --timeout 120 --memory-size 256 --region "${REGION}" --query 'LastUpdateStatus' --output text
echo "✓ Code deployed."

# ----- 3b. Re-assert the schedule's expression + state (no IAM) -------------
# alpha-engine-config-I11812. The schedule's cadence and its armed state are
# owned by this repo (SCHED_CRON above, automation_pause.json via pause_state)
# and re-asserted by every deploy, so the merge that changes either is the
# apply — the same reasoning as alert-drain-liveness-probe's step 4b. Only
# scheduler:UpdateSchedule + iam:PassRole on the existing scheduler role are
# used; creating the schedule or its role stays --bootstrap.
TARGET="{\"Arn\":\"${FN_ARN}\",\"RoleArn\":\"${SCHED_ROLE_ARN}\",\"Input\":\"{}\"}"
if aws scheduler get-schedule --name "${SCHED_NAME}" --region "${REGION}" --query 'Name' --output text >/dev/null 2>&1; then
  echo "Re-asserting Scheduler rule: ${SCHED_NAME} → ${SCHED_CRON} ($(pause_state "${SCHED_NAME}"))"
  run aws scheduler update-schedule --name "${SCHED_NAME}" --state "$(pause_state "${SCHED_NAME}")" \
    --schedule-expression "${SCHED_CRON}" --flexible-time-window '{"Mode":"OFF"}' \
    --target "${TARGET}" --region "${REGION}" --query 'ScheduleArn' --output text
else
  echo "Scheduler rule ${SCHED_NAME} does not exist — run deploy.sh --bootstrap to create it."
fi

# ----- 4. Smoke (real invoke — writes crypto/holdings.json if addresses exist) ---

# shellcheck source=infrastructure/lambdas/_shared/smoke.sh
source "${SCRIPT_DIR}/../_shared/smoke.sh"
if $SMOKE; then
  echo ""
  echo "Smoke-testing via direct invoke (⚠ a real run — writes crypto/holdings.json)..."
  RESP=$(mktemp)
  INVOKE_STDOUT=$(aws lambda invoke --function-name "${FUNCTION_NAME}" \
    --cli-binary-format raw-in-base64-out --payload '{}' \
    --region "${REGION}" "${RESP}")
  cat "${RESP}"; echo ""
  assert_no_function_error "${INVOKE_STDOUT}" "${RESP}"
  rm -f "${RESP}"
fi
