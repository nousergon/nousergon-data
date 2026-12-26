#!/usr/bin/env bash
# deploy.sh — Create or update the alpha-engine-overseer-liveness-probe Lambda
# and wire its EventBridge Scheduler rules.
#
# WHY (alpha-engine-config-I2831, epic I2821): ONE registry-driven watch-plane
# liveness probe. It iterates infrastructure/overseer/playbooks.yaml (BUNDLED
# into the zip here, same as overseer-dispatcher) and runs each playbook's
# declared `liveness` checks + the top-level `watch_plane_liveness` checks —
# config-drift wiring (EventBridge rules / Step Functions / dispatcher Lambdas /
# launch config) AND groom-style run-window accounting — replacing the two
# per-probe enumerations (sf-watch-reclaim-sweep-handler's wiring checks, migrated here;
# groom-liveness-probe, fully migrated + deleted). Read-only + silent-unless-
# broken. The sf-watch reclaim-checker (config#2270) + disabled-window sweep
# (config#2257) ACTION paths STAY in the slimmed sf-watch-reclaim-sweep-handler.
#
# IAM (iam-policy.json): logs + ssm:GetParameter (Telegram creds) + read-only
# events:DescribeRule/ListTargetsByRule + states:DescribeStateMachine +
# lambda:GetFunctionConfiguration + ec2:Describe{Images,SecurityGroups,Subnets}
# + sqs:GetQueueUrl + s3 Get/List on the run-window prefixes + s3 Get/Put on the
# dedup state key + the krepis.alerts state (markers, tier registry, bus). NO InvokeFunction / EC2
# mutate — this probe never acts.
#
# alpha-engine-config-I2901/I2906 (2026-07-21): added states:ListExecutions +
# states:DescribeExecution (sf-watch invocation-success check) + s3:GetObject
# on the 3 sf-watch watch-log prefixes + scheduler:GetSchedule (the 4
# router-targeting EventBridge Scheduler schedules) to iam-policy.json. These
# grants are NOT yet applied to the live role — an operator must re-run
# `deploy.sh --bootstrap` (idempotent put-role-policy) to pick them up. Until
# then the two new check types will AccessDenied (fail-loud) on their next
# scheduled invocation once this code is deployed — see the PR body for why
# the code deploy itself is ALSO held pending that same bootstrap pass.
#
# alpha-engine-config-I5262 (2026-07-29): added s3:GetObject + s3:ListBucket
# on the ci_watch/* prefix (ci-watch dispatch-invocation-success check, a new
# subtype of the generalized dispatch_outcome check that reads
# ci_watch/_control/dispatched/ records and asserts matching completion markers
# at ci_watch/_control/completed/). Also added the same for groom/*
# dispatch-ledger and alert-drain/* completion markers (all three dispatch
# families). An operator must re-run `deploy.sh --apply-iam` to pick these up.
#
# I4480 (2026-07-31): added lambda:InvokeFunction for
# alpha-engine-overseer-backstop-responder to iam-policy.json (the liveness
# probe can now invoke the backstop responder). Not yet applied to the live
# role — an operator must run `deploy.sh --apply-iam` or `--bootstrap` to
# pick it up.
#
# I7042 (2026-08-12): added the `sqs_dlq_content` check (non-destructive DLQ
# content sample -> S3 summary + CloudWatch metric + a finding per
# error/critical body). New IAM grants: sqs:GetQueueAttributes +
# sqs:ReceiveMessage scoped to nousergon-overseer-intake-dlq only (read-only —
# no DeleteMessage/PurgeQueue anywhere in this policy), s3:PutObject on
# overseer/dlq_reports/*, cloudwatch:PutMetricData namespace-scoped to
# AlphaEngine/Overseer. Applied in-session via `deploy.sh --apply-iam` ahead
# of the PR merging (this Lambda's own convention: merging has zero live
# effect until an operator re-runs bootstrap/apply-iam).
#
# Cadence (UTC): twice daily, offset from the slimmed sf-watch probe's sweep
# cadence (06:45/14:45) purely to avoid simultaneous invocation — this is a
# config-drift + run-window check, not tied to any pipeline's own schedule:
#   06:50 daily   cron(50 6 * * ? *)
#   14:50 daily   cron(50 14 * * ? *)
#
# Managed OUTSIDE CloudFormation — mirrors the sibling dispatchers/probes
# (narrow OIDC blast radius, operator-deployed only). Merging the PR has ZERO
# live effect until an operator runs this with --bootstrap.
#
# Usage:
#   bash .../overseer-liveness-probe/deploy.sh             # update code only
#   bash .../overseer-liveness-probe/deploy.sh --bootstrap # first-time create + wire schedules
#   bash .../overseer-liveness-probe/deploy.sh --apply-iam # re-apply iam-policy.json only (no bootstrap side effects, config#2825)
#   bash .../overseer-liveness-probe/deploy.sh --dry-run   # show actions, do not apply
#   bash .../overseer-liveness-probe/deploy.sh --smoke     # invoke once (read-only; pings only on a real problem)

set -euo pipefail

# alpha-engine-config-I6619: --state must come from the automation-pause
# manifest, not from the API default (ENABLED). See infrastructure/lambdas/_shared/pause.sh.
# shellcheck source=infrastructure/lambdas/_shared/pause.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../_shared/pause.sh"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../_shared/apply_iam_policy.sh"
FUNCTION_NAME="alpha-engine-overseer-liveness-probe"
ROLE_NAME="alpha-engine-overseer-liveness-probe-role"
POLICY_NAME="alpha-engine-overseer-liveness-probe-policy"
SCHED_ROLE_NAME="alpha-engine-overseer-liveness-probe-scheduler-role"
SCHED_POLICY_NAME="invoke-overseer-liveness-probe"
REGION="${AWS_REGION:-us-east-1}"
# shellcheck source=infrastructure/lambdas/_shared/account_id.sh
source "${SCRIPT_DIR}/../_shared/account_id.sh"
ACCOUNT_ID="$(resolve_account_id)"

FN_ARN="arn:aws:lambda:${REGION}:${ACCOUNT_ID}:function:${FUNCTION_NAME}"
SCHED_ROLE_ARN="arn:aws:iam::${ACCOUNT_ID}:role/${SCHED_ROLE_NAME}"

SCHED_NAMES=(
  "alpha-engine-overseer-liveness-0650-daily"
  "alpha-engine-overseer-liveness-1450-daily"
)
SCHED_CRONS=(
  "cron(50 6 * * ? *)"
  "cron(50 14 * * ? *)"
)
SCHED_PREFIX="alpha-engine-overseer-liveness-"

# DRY_RUN honors an ambient env var (true/1/yes) as well as --dry-run, so
# DRY_RUN=1/true from a caller's shell no-ops instead of silently deploying
# (alpha-engine-config-I2752 incident class, 2026-07-16).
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
source "${SCRIPT_DIR}/../_shared/run_handler_tests.sh"
run_handler_tests "${SCRIPT_DIR}" boto3 pyyaml -r "${SCRIPT_DIR}/requirements.txt"

# ----- 1. Package: pip install deps + zip handler + bundle registry ---------

LAMBDAS_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
PKG=$(mktemp -d)
trap "rm -rf '$PKG'" EXIT

echo "Installing deps into ${PKG} (Lambda-safe Docker pip)..."
bash "${LAMBDAS_DIR}/lambda_pip_install.sh" "${PKG}" "${SCRIPT_DIR}/requirements.txt"

cp "${SCRIPT_DIR}/index.py" "${PKG}/index.py"
# The playbook registry is this probe's check table — bundled from the repo
# SSoT so a registry edit deploys through the normal code path (mirrors
# overseer-dispatcher/deploy.sh; pinned by
# tests/test_overseer_playbook_registry.py::test_liveness_probe_bundles_registry).
cp "${SCRIPT_DIR}/../../overseer/playbooks.yaml" "${PKG}/playbooks.yaml"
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

  TRUST_POLICY='{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"lambda.amazonaws.com"},"Action":"sts:AssumeRole"}]}'
  if ! aws iam get-role --role-name "${ROLE_NAME}" --query 'Role.RoleName' --output text >/dev/null 2>&1; then
    echo "  Creating IAM role: ${ROLE_NAME}"
    run aws iam create-role --role-name "${ROLE_NAME}" \
      --assume-role-policy-document "${TRUST_POLICY}" --query 'Role.RoleName' --output text
  else
    echo "  IAM role exists: ${ROLE_NAME}"
  fi

  echo "  Applying inline policy: ${POLICY_NAME}"
  run aws iam put-role-policy --role-name "${ROLE_NAME}" --policy-name "${POLICY_NAME}" \
    --policy-document "file://${SCRIPT_DIR}/iam-policy.json"

  if ! $DRY_RUN; then echo "  Waiting 10s for IAM role propagation..."; sleep 10; fi

  ROLE_ARN="arn:aws:iam::${ACCOUNT_ID}:role/${ROLE_NAME}"
  if ! aws lambda get-function --function-name "${FUNCTION_NAME}" --query 'Configuration.FunctionName' --output text >/dev/null 2>&1; then
    echo "  Creating Lambda: ${FUNCTION_NAME}"
    run aws lambda create-function --function-name "${FUNCTION_NAME}" \
      --runtime python3.12 --role "${ROLE_ARN}" --handler index.handler \
      --zip-file "fileb://${ZIP}" --timeout 60 --memory-size 256 \
      --environment 'Variables={LOG_LEVEL=INFO,ALPHA_ENGINE_DEPLOYED=1,ACCOUNT_ID='"${ACCOUNT_ID}"'}' --region "${REGION}" \
      --query 'FunctionArn' --output text
  else
    echo "  Lambda exists, code will be updated in step 3"
  fi

  SCHED_TRUST='{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"scheduler.amazonaws.com"},"Action":"sts:AssumeRole"}]}'
  if ! aws iam get-role --role-name "${SCHED_ROLE_NAME}" --query 'Role.RoleName' --output text >/dev/null 2>&1; then
    echo "  Creating Scheduler execution role: ${SCHED_ROLE_NAME}"
    run aws iam create-role --role-name "${SCHED_ROLE_NAME}" \
      --assume-role-policy-document "${SCHED_TRUST}" \
      --description "EventBridge Scheduler role: invoke ${FUNCTION_NAME} on the liveness cadence" \
      --query 'Role.RoleName' --output text
  else
    echo "  Scheduler execution role exists: ${SCHED_ROLE_NAME}"
  fi
  SCHED_INVOKE_POLICY="{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":[\"lambda:InvokeFunction\"],\"Resource\":\"${FN_ARN}\"}]}"
  echo "  Applying Scheduler invoke policy: ${SCHED_POLICY_NAME}"
  run aws iam put-role-policy --role-name "${SCHED_ROLE_NAME}" --policy-name "${SCHED_POLICY_NAME}" \
    --policy-document "${SCHED_INVOKE_POLICY}"

  if ! $DRY_RUN; then echo "  Waiting 10s for Scheduler role propagation..."; sleep 10; fi

  for i in "${!SCHED_NAMES[@]}"; do
    name="${SCHED_NAMES[$i]}"
    cron="${SCHED_CRONS[$i]}"
    target="{\"Arn\":\"${FN_ARN}\",\"RoleArn\":\"${SCHED_ROLE_ARN}\",\"Input\":\"{}\"}"
    if aws scheduler get-schedule --name "${name}" --region "${REGION}" --query 'Name' --output text >/dev/null 2>&1; then
      echo "  Updating Scheduler rule: ${name} → ${cron}"
      run aws scheduler update-schedule --name "${name}" --state "$(pause_state "${name}")" --schedule-expression "${cron}" \
        --schedule-expression-timezone "UTC" --flexible-time-window '{"Mode":"OFF"}' \
        --target "${target}" --region "${REGION}" --query 'ScheduleArn' --output text
    else
      echo "  Creating Scheduler rule: ${name} → ${cron}"
      run aws scheduler create-schedule --name "${name}" --state "$(pause_state "${name}")" --schedule-expression "${cron}" \
        --schedule-expression-timezone "UTC" --flexible-time-window '{"Mode":"OFF"}' \
        --target "${target}" --region "${REGION}" --query 'ScheduleArn' --output text
    fi
    if ! $DRY_RUN; then
      aws scheduler get-schedule --name "${name}" --region "${REGION}" --query 'Name' --output text >/dev/null \
        || { echo "ERROR: Scheduler rule ${name} not found after create/update" >&2; exit 1; }
    fi
  done

  # Prune reconciliation: delete any live rule under SCHED_PREFIX not in SCHED_NAMES.
  echo "  Pruning orphaned Scheduler rules under prefix ${SCHED_PREFIX}..."
  LIVE_RULES=$(aws scheduler list-schedules --name-prefix "${SCHED_PREFIX}" --region "${REGION}" --query 'Schedules[].Name' --output text 2>/dev/null || echo "")
  for live in ${LIVE_RULES}; do
    keep=false
    for want in "${SCHED_NAMES[@]}"; do [ "${live}" = "${want}" ] && { keep=true; break; }; done
    if ! $keep; then
      echo "    Deleting orphaned Scheduler rule: ${live}"
      run aws scheduler delete-schedule --name "${live}" --region "${REGION}"
    fi
  done
fi

# ----- 3. Update function code (always, idempotent) -------------------------

# New-Lambda safety: the auto-deploy-on-merge workflow runs this flagless (no
# --bootstrap), but the OIDC deploy role cannot create the IAM role / Lambda /
# scheduler rules — an operator must run --bootstrap first. Until then the
# function does not exist, and a bare update-function-code would FAIL the deploy
# workflow (notify-main-failure). Skip gracefully instead, so merging this stays
# GREEN and activation is cleanly deferred to the operator bootstrap.
if ! $BOOTSTRAP && ! aws lambda get-function --function-name "${FUNCTION_NAME}" --region "${REGION}" >/dev/null 2>&1; then
  echo "NOTE: ${FUNCTION_NAME} is not bootstrapped yet (function does not exist)."
  echo "      Skipping code deploy — an operator must run 'deploy.sh --bootstrap'"
  echo "      first (creates the role + Lambda + 2 scheduler rules)."
  exit 0
fi

echo "Updating Lambda function code: ${FUNCTION_NAME}"
run aws lambda update-function-code --function-name "${FUNCTION_NAME}" \
  --zip-file "fileb://${ZIP}" --region "${REGION}" --query 'LastUpdateStatus' --output text

if ! $DRY_RUN; then
  aws lambda wait function-updated --function-name "${FUNCTION_NAME}" --region "${REGION}"
fi

verify_code_deployed "${FUNCTION_NAME}" "${REGION}" "${ZIP}"

echo "✓ Code deployed."

# ----- 4. Check IAM policy against live (READ-ONLY — I9045) ----------------
# This path deploys CODE ONLY and mutates no IAM, which is what every
# deploy-*.yml header has always claimed. It was not true until 2026-08-29: the
# old call here issued `aws iam put-role-policy` on every merge and classified
# the inevitable AccessDenied as expected, so each merge left a CloudTrail
# AccessDenied on iam:PutRolePolicy from an identity that must never hold it
# (single-writer rule; identity-access-policy.md §4 — the answer to a denied
# write is not to grant it, and here it was not to make the call).
#
# What runs instead compares live IAM to iam-policy.json and, on drift, prints
# the exact operator command. IAM writes live behind --bootstrap and
# --apply-iam, where an operator states the intent with a flag.
#
# No `||` here on purpose (alpha-engine-config-I7338): a broken checker — this
# helper not sourced at all, an unreadable iam-policy.json — aborts the deploy
# under `set -e` rather than printing a reassurance.
check_iam_policy_on_deploy "${ROLE_NAME}" "${POLICY_NAME}" "${SCRIPT_DIR}/iam-policy.json"

echo "Updating Lambda environment..."
run aws lambda update-function-configuration \
  --function-name "${FUNCTION_NAME}" \
  --environment 'Variables={LOG_LEVEL=INFO,ALPHA_ENGINE_DEPLOYED=1,ACCOUNT_ID='"${ACCOUNT_ID}"'}' \
  --region "${REGION}" \
  --query 'LastUpdateStatus' --output text
if ! $DRY_RUN; then
  aws lambda wait function-updated --function-name "${FUNCTION_NAME}" --region "${REGION}"
fi

# ----- 4. Smoke (synthetic invoke; read-only — only pings on a REAL problem) -

# shellcheck source=infrastructure/lambdas/_shared/smoke.sh
source "${SCRIPT_DIR}/../_shared/smoke.sh"
if $SMOKE; then
  echo ""
  echo "Smoke-testing via direct invoke (read-only wiring check)..."
  RESP=$(mktemp)
  INVOKE_STDOUT=$(aws lambda invoke --function-name "${FUNCTION_NAME}" --cli-binary-format raw-in-base64-out \
    --payload '{}' --region "${REGION}" "${RESP}")
  cat "${RESP}"; echo ""
  assert_no_function_error "${INVOKE_STDOUT}" "${RESP}"
  rm -f "${RESP}"
fi
