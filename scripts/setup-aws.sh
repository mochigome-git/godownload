#!/usr/bin/env bash
# Let GitHub Actions deploy godownload to ONE AWS account (see docs/deploy.md).
# Run in AWS CloudShell of that account, as an IAM admin. Safe to run again.
#
# Usage: bash setup-aws.sh dev|gim|gcl [function name]

set -euo pipefail

TARGET="${1:-}"
FUNCTION="${2:-godownload}"
REPO=mochigome-git/godownload
ROLE=godownload-deploy

case "$TARGET" in
  dev | gim | gcl) ;;
  *) echo "Usage: $0 dev|gim|gcl [function name]" >&2; exit 1 ;;
esac

ACCOUNT="$(aws sts get-caller-identity --query Account --output text)"

echo "Looking for $FUNCTION in account $ACCOUNT..."
REGIONS=()
for r in $(aws ec2 describe-regions --query 'Regions[].RegionName' --output text); do
  if aws lambda get-function-configuration --function-name "$FUNCTION" --region "$r" >/dev/null 2>&1; then
    REGIONS+=("$r")
  fi
done
if [[ ${#REGIONS[@]} -ne 1 ]]; then
  echo "Expected $FUNCTION in one region, found ${#REGIONS[@]}: ${REGIONS[*]:-none}. Nothing was changed." >&2
  exit 1
fi
REGION="${REGIONS[0]}"
echo "Found in $REGION"

OIDC=arn:aws:iam::$ACCOUNT:oidc-provider/token.actions.githubusercontent.com
if aws iam get-open-id-connect-provider --open-id-connect-provider-arn "$OIDC" >/dev/null 2>&1; then
  echo "GitHub login provider: already exists"
else
  aws iam create-open-id-connect-provider --url https://token.actions.githubusercontent.com \
    --client-id-list sts.amazonaws.com >/dev/null
  echo "GitHub login provider: created"
fi

TRUST="$(cat <<JSON
{"Version":"2012-10-17","Statement":[{
  "Effect":"Allow",
  "Principal":{"Federated":"$OIDC"},
  "Action":"sts:AssumeRoleWithWebIdentity",
  "Condition":{"StringEquals":{
    "token.actions.githubusercontent.com:aud":"sts.amazonaws.com",
    "token.actions.githubusercontent.com:sub":"repo:$REPO:environment:$TARGET"}}}]}
JSON
)"
POLICY="$(cat <<JSON
{"Version":"2012-10-17","Statement":[{
  "Effect":"Allow",
  "Action":["lambda:GetFunction","lambda:GetFunctionConfiguration","lambda:UpdateFunctionCode","lambda:InvokeFunction"],
  "Resource":"arn:aws:lambda:$REGION:$ACCOUNT:function:$FUNCTION"}]}
JSON
)"

if aws iam get-role --role-name "$ROLE" >/dev/null 2>&1; then
  aws iam update-assume-role-policy --role-name "$ROLE" --policy-document "$TRUST"
  echo "Role $ROLE: updated"
else
  aws iam create-role --role-name "$ROLE" --assume-role-policy-document "$TRUST" >/dev/null
  echo "Role $ROLE: created"
fi
aws iam put-role-policy --role-name "$ROLE" --policy-name deploy --policy-document "$POLICY"

echo
echo "In GitHub: $REPO > Settings > Environments > $TARGET > Environment variables"
echo "  AWS_ACCOUNT_ID = $ACCOUNT"
[[ "$REGION" == ap-southeast-1 ]] || echo "  AWS_REGION = $REGION"
[[ "$FUNCTION" == godownload ]] || echo "  FUNCTION_NAME = $FUNCTION"
