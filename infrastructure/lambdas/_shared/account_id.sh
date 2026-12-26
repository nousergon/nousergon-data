# shellcheck shell=bash
#
# account_id.sh — resolve the AWS account id at run time, sourced by every
# deploy script that builds an ARN.
#
# WHY: this repository is public. Deploy scripts used to carry the account id
# as a hard-coded default (`ACCOUNT_ID="${ACCOUNT_ID:-<literal>}"`), so the
# id sat in tracked files. The caller's own credentials already name the
# account; `sts get-caller-identity` needs no IAM grant, so every identity
# that can deploy can resolve it. tests/test_no_aws_account_id_in_tracked_files.py
# keeps the literal from coming back.
#
# resolve_account_id -> prints the 12-digit account id, or fails (non-zero)
# with a message naming the cause. An explicit ACCOUNT_ID in the environment
# wins, so a caller can pin it without credentials (tests, dry renders).
resolve_account_id() {
  local id="${ACCOUNT_ID:-}"
  if [ -z "${id}" ]; then
    id="$(aws sts get-caller-identity --query Account --output text 2>/dev/null)" || id=""
  fi
  if ! printf '%s' "${id}" | grep -qE '^[0-9]{12}$'; then
    echo "resolve_account_id: no AWS account id (set ACCOUNT_ID, or run with AWS credentials so sts get-caller-identity answers); got '${id}'" >&2
    return 1
  fi
  printf '%s\n' "${id}"
}
