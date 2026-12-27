#!/usr/bin/env bash
# infrastructure/deploy-infrastructure.sh — deploy the shared-parts stack.
#
# Uploads the CloudFormation template to S3 and updates the stack from there.
#
# Usage:
#   bash infrastructure/deploy-infrastructure.sh              # deploy/update
#   bash infrastructure/deploy-infrastructure.sh --dry-run    # upload + validate only

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
BUCKET="alpha-engine-research"
STACK_NAME="alpha-engine-orchestration"
TEMPLATE="$SCRIPT_DIR/cloudformation/alpha-engine-orchestration.yaml"
TEMPLATE_S3_KEY="infrastructure/alpha-engine-orchestration.yaml"
REGION="us-east-1"
TEMPLATE_URL="https://${BUCKET}.s3.${REGION}.amazonaws.com/${TEMPLATE_S3_KEY}"

# Baked into the stack's git-sha tag. CI supplies $GITHUB_SHA.
GIT_SHA="${GITHUB_SHA:-$(git -C "$REPO_ROOT" rev-parse HEAD 2>/dev/null || echo unknown)}"

DRY_RUN=false
for arg in "$@"; do
    case "$arg" in
        --dry-run) DRY_RUN=true ;;
        *) echo "unknown argument: $arg" >&2; exit 2 ;;
    esac
done

echo "==> Uploading and validating the template (stack $STACK_NAME, $GIT_SHA)..."
aws s3 cp "$TEMPLATE" "s3://$BUCKET/$TEMPLATE_S3_KEY" --quiet
aws cloudformation validate-template --template-url "$TEMPLATE_URL" --query "Description" --output text

if $DRY_RUN; then
    echo "Dry run complete. The stack was not changed."
    exit 0
fi

echo "==> Deploying CloudFormation stack..."

# Check if stack exists
STACK_STATUS=$(aws cloudformation describe-stacks --stack-name "$STACK_NAME" --query "Stacks[0].StackStatus" --output text 2>/dev/null || echo "DOES_NOT_EXIST")

# Terminal / unusable states surface loudly instead of being silently
# skipped. 2026-04-20 incident: a stack sitting in ROLLBACK_COMPLETE
# was masked by the old `|| echo "no updates needed"` catch — the new
# UnscoredBuyCandidatesGap alarm from PR #72 was never actually created
# but the deploy script reported success. Never again.
case "$STACK_STATUS" in
    ROLLBACK_COMPLETE | ROLLBACK_FAILED | UPDATE_ROLLBACK_FAILED | CREATE_FAILED | DELETE_FAILED)
        echo "  ERROR: stack $STACK_NAME is in terminal state $STACK_STATUS — CloudFormation refuses to update."
        echo "         Remediation (one-time): run the import change-set flow to adopt pre-existing resources."
        echo "         See nous-ergon-ops/alpha-engine-data/infrastructure/cloudformation/resources-to-import.json (private ops repo) + the README section"
        echo "         'Recovering from ROLLBACK_COMPLETE' for the exact aws commands."
        exit 1
        ;;
    "" )
        echo "  ERROR: empty stack status from describe-stacks — aborting to avoid acting on partial state."
        exit 1
        ;;
esac

# Stack tags: git-sha (deploy-drift stamp) and system (fleet cost-attribution
# key, alpha-engine-config-I10905). Stack-level tags propagate to every taggable
# resource, so the deploy role needs the matching *:TagResource / ListTags*
# actions per resource type; github-actions-cfn-sf-stack-deploy already holds
# them (git-sha changes on every deploy and exercises the same calls).
if [ "$STACK_STATUS" = "DOES_NOT_EXIST" ]; then
    echo "  Creating new stack..."
    aws cloudformation create-stack \
        --stack-name "$STACK_NAME" \
        --template-url "$TEMPLATE_URL" \
        --capabilities CAPABILITY_NAMED_IAM \
        --tags "Key=git-sha,Value=$GIT_SHA" "Key=system,Value=alpha-engine-orchestration" \
        --query "StackId" --output text
    echo "  Waiting for stack creation..."
    aws cloudformation wait stack-create-complete --stack-name "$STACK_NAME"
else
    echo "  Updating existing stack (current status: $STACK_STATUS)..."
    UPDATE_OUT="$(mktemp)"
    trap "rm -f '$UPDATE_OUT'" EXIT
    set +e
    aws cloudformation update-stack \
        --stack-name "$STACK_NAME" \
        --template-url "$TEMPLATE_URL" \
        --capabilities CAPABILITY_NAMED_IAM \
        --tags "Key=git-sha,Value=$GIT_SHA" "Key=system,Value=alpha-engine-orchestration" \
        --query "StackId" --output text > "$UPDATE_OUT" 2>&1
    UPDATE_RC=$?
    set -e
    if [ $UPDATE_RC -eq 0 ]; then
        echo "  update-stack submitted — waiting for completion..."
        aws cloudformation wait stack-update-complete --stack-name "$STACK_NAME"
    elif grep -q "No updates are to be performed" "$UPDATE_OUT"; then
        # Only one AWS response is an acceptable no-op: template + tags unchanged.
        # Every other error (including IAM denial, validation, rollback state)
        # still exits non-zero because it means the deploy DIDN'T happen.
        echo "  No updates needed (template + git-sha + system tags both current)."
    else
        echo "  ERROR: update-stack failed with rc=$UPDATE_RC:"
        cat "$UPDATE_OUT"
        exit 1
    fi
fi

echo ""
echo "═══════════════════════════════════════════════════════════════"
echo "  Infrastructure deploy complete."
echo "═══════════════════════════════════════════════════════════════"
