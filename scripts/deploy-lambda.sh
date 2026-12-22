#!/usr/bin/env bash
# Put new code on an existing Lambda function and check that it starts.
#
# Usage: ./scripts/deploy-lambda.sh <function name> <zip>
#
# Changes the code only. Settings (environment variables, memory, timeout) come from
# template.yaml and are changed with `make deploy`.

set -euo pipefail

FUNCTION="${1:?function name}"
ZIP="${2:?zip file}"

read -r arch memory storage < <(aws lambda get-function-configuration --function-name "$FUNCTION" \
  --query '[Architectures[0],MemorySize,EphemeralStorage.Size]' --output text)

if [[ "$arch" != arm64 ]]; then
  echo "::error::$FUNCTION runs on $arch, but this package is built for arm64. Nothing was changed."
  exit 1
fi

# Large exports need the memory and /tmp set in template.yaml
if ((memory < 1769 || storage < 2048)); then
  echo "::warning::$FUNCTION has $memory MB memory and $storage MB /tmp; template.yaml sets 1769 and 2048. Large exports may fail until 'make deploy' is run for it."
fi

aws lambda update-function-code --function-name "$FUNCTION" --zip-file "fileb://$ZIP" \
  --query CodeSha256 --output text
aws lambda wait function-updated-v2 --function-name "$FUNCTION"

out="$(mktemp)"
error="$(aws lambda invoke --function-name "$FUNCTION" --cli-binary-format raw-in-base64-out \
  --payload '{"rawPath":"/health","requestContext":{"http":{"method":"GET","path":"/health"}}}' \
  --query FunctionError --output text "$out")"

if [[ "$error" != None ]] || ! jq -e '.statusCode == 200' "$out" >/dev/null; then
  echo "::error::$FUNCTION was updated but its health check failed: $(cat "$out")"
  exit 1
fi
echo "$FUNCTION is healthy: $(jq -r .body "$out")"
