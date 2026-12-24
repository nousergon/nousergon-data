# shellcheck shell=bash
#
# smoke.sh — the ONE assertion every deploy.sh's --smoke path calls after
# invoking its Lambda: did the handler CRASH. Nothing else.
# (alpha-engine-config-I7535, following the I7379 fix on one script.)
#
# WHY. `aws lambda invoke` exits 0 when the handler RAISES — a handler
# exception is a successful *invocation* carrying a `FunctionError: Unhandled`
# header (present on the invoke command's OWN stdout, not the response
# payload file) and an `{"errorType": ..., "errorMessage": ...}` body in the
# response payload file. Measured 2026-08-17: all 31 `--smoke` paths in this
# repo sent that stdout to `/dev/null`, printed the response body, and fell
# through to `exit 0` regardless of its content. An operator running
# `deploy.sh --smoke` against a completely broken handler saw output and a
# zero exit, and read it as a pass.
#
# This is deliberately UNIVERSAL: "did the handler crash" needs no
# per-handler knowledge. Per-handler semantic success checks (e.g. `grep -q
# '"fired": *true'` in eod-success-friday-shell-trigger/deploy.sh) are a
# SEPARATE, additional assertion — keep them, and run this one first, since a
# crashed handler can also fail a semantic check for the wrong reason.
#
# Usage — call immediately after `aws lambda invoke`, capturing the invoke
# command's OWN stdout (not the response file) instead of discarding it:
#
#   RESP=$(mktemp)
#   INVOKE_STDOUT=$(aws lambda invoke \
#     --function-name "${FUNCTION_NAME}" \
#     --cli-binary-format raw-in-base64-out \
#     --payload '{}' \
#     --region "${REGION}" \
#     "${RESP}")
#   cat "${RESP}"
#   echo ""
#   assert_no_function_error "${INVOKE_STDOUT}" "${RESP}"
#   rm -f "${RESP}"
#
# Fails loud: prints the crash's errorType/errorMessage to stderr and exits
# non-zero. Never warns and continues — a swallowed crash here is exactly the
# defect this file exists to close.

assert_no_function_error() {
  local invoke_stdout="${1:?assert_no_function_error: invoke stdout required}"
  local resp_file="${2:?assert_no_function_error: response file required}"

  python3 - "${invoke_stdout}" "${resp_file}" <<'PY'
import json
import sys

invoke_stdout, resp_path = sys.argv[1], sys.argv[2]

# Signal 1: the invoke command's OWN stdout carries FunctionError when the
# handler raised. This is what every deploy.sh in this repo was piping to
# /dev/null.
function_error = None
try:
    invoke_doc = json.loads(invoke_stdout) if invoke_stdout.strip() else {}
    if isinstance(invoke_doc, dict):
        function_error = invoke_doc.get("FunctionError")
except json.JSONDecodeError:
    # Malformed invoke stdout is itself abnormal (the AWS CLI always emits
    # valid JSON here absent --query/--output). Fail loud rather than
    # silently treating "could not parse" as "did not crash".
    print(
        "SMOKE FAILED: could not parse `aws lambda invoke`'s own stdout as "
        f"JSON: {invoke_stdout!r}. Do not pass --query/--output to the "
        "invoke call that feeds assert_no_function_error.",
        file=sys.stderr,
    )
    sys.exit(1)

# Signal 2: the response payload body carries errorType/errorMessage on a
# crash (the standard Lambda Python-runtime unhandled-exception shape).
error_type = None
error_message = None
try:
    with open(resp_path, encoding="utf-8") as f:
        body = json.load(f)
    if isinstance(body, dict):
        error_type = body.get("errorType")
        error_message = body.get("errorMessage")
except (OSError, json.JSONDecodeError):
    # An unreadable/non-JSON response body is not this function's concern —
    # a per-handler assertion (if any) downstream of this call is what
    # judges response SHAPE. This function only judges "did it crash".
    pass

if function_error or error_type:
    print(
        "SMOKE FAILED: the handler CRASHED — FunctionError="
        f"{function_error!r} errorType={error_type!r}.",
        file=sys.stderr,
    )
    if error_message:
        print(f"  {error_message}", file=sys.stderr)
    sys.exit(1)

sys.exit(0)
PY
}
