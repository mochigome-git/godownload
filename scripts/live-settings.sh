#!/bin/sh
# Prints the CORS settings of the live function as SAM parameters, so that
# `make deploy` keeps them. Sites differ: behind CloudFront the Lambda sends
# the CORS headers; a site called on its Function URL has the CORS list there.
# Using both sends the headers twice, and browsers refuse that.
#
# usage: live-settings.sh FUNCTION REGION
# Prints nothing for a function that doesn't exist yet (template defaults).
set -eu
fn="$1"
region="$2"

if ! proxy=$(aws lambda get-function-configuration --function-name "$fn" --region "$region" --query Environment.Variables.BEHIND_PROXY --output text 2>&1); then
  case "$proxy" in
    *ResourceNotFoundException*) exit 0 ;;
  esac
  echo "Cannot read the live function, not deploying: $proxy" >&2
  exit 1
fi
if [ "$proxy" != "true" ]; then proxy=false; fi

if ! origins=$(aws lambda get-function-url-config --function-name "$fn" --region "$region" --query 'Cors.AllowOrigins[]' --output text 2>&1); then
  case "$origins" in
    *ResourceNotFoundException*) origins="" ;;
    *)
      echo "Cannot read the live function URL, not deploying: $origins" >&2
      exit 1
      ;;
  esac
fi
if [ "$origins" = "None" ]; then origins=""; fi
# Text output separates the origins with tabs
origins=$(printf '%s' "$origins" | tr -s '\t\r\n ' ',')

origins="${origins%,}"
# sam refuses an empty value
echo "BehindProxy=$proxy CorsOrigins=${origins:-none}"
