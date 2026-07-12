#!/bin/bash
# deploy_dashboard.sh — Build React app and upload to S3 + CloudFront invalidation
# ==================================================================================
#
# WHAT THIS SCRIPT DOES:
#   1. Reads CDK stack outputs to get API URL and CloudFront distribution ID
#   2. Sets REACT_APP_API_URL so the build bakes in the live API endpoint
#   3. Runs `npm run build` to produce an optimised production bundle
#   4. Syncs the build/ directory to the S3 dashboard bucket
#   5. Invalidates the CloudFront cache so users get the new version immediately
#
# WHY CLOUDFRONT CACHE INVALIDATION?
#   CloudFront caches your files at edge locations for the TTL you configured
#   (we set CACHING_OPTIMIZED which can cache up to ~31536000s = 1 year).
#   After you upload new files to S3, CloudFront's cached copies are still old.
#   Users would get the old version until the cache expires.
#
#   Invalidation: tell CloudFront to evict all cached objects ("/*") so the
#   next request to each edge location fetches fresh files from S3.
#
#   Cost: first 1000 invalidations per month are free. After: $0.005 per path.
#   "/*" counts as 1 invalidation path. For a dev dashboard: always free.
#
#   Invalidation propagation: takes 30-60 seconds to reach all edge locations.
#   After this script completes, wait ~60s before testing the live URL.
#
# USAGE:
#   cd ecommerce_pipeline/
#   chmod +x scripts/deploy_dashboard.sh
#   ./scripts/deploy_dashboard.sh
#
# PREREQUISITES:
#   - AWS CLI configured
#   - CDK deployed (cdk deploy --all --outputs-file cdk-outputs.json)
#   - Node.js + npm installed (for building React app)
#   - jq installed (for parsing JSON): brew install jq

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
DASHBOARD_DIR="$PROJECT_DIR/dashboard"
CDK_OUTPUTS="$PROJECT_DIR/cdk-outputs.json"

echo "================================================================"
echo " E-Commerce Pipeline — Dashboard Deploy"
echo "================================================================"
echo ""

# ── Step 1: Read CDK outputs ──────────────────────────────────────────
if [ ! -f "$CDK_OUTPUTS" ]; then
  echo "ERROR: $CDK_OUTPUTS not found."
  echo "Run first: cdk deploy --all --outputs-file cdk-outputs.json"
  exit 1
fi

# Parse values from CDK outputs JSON using jq
# CDK outputs format: {"StackName": {"OutputKey": "OutputValue"}}
API_ENDPOINT=$(jq -r '.ApiStack.ApiEndpoint // empty' "$CDK_OUTPUTS")
DASHBOARD_BUCKET=$(jq -r '.ApiStack.DashboardBucketName // empty' "$CDK_OUTPUTS")
CF_DISTRIBUTION_ID=$(jq -r '.ApiStack.CloudFrontDistributionId // empty' "$CDK_OUTPUTS")
CF_DOMAIN=$(jq -r '.ApiStack.DashboardUrl // empty' "$CDK_OUTPUTS" | sed 's|https://||')

if [ -z "$API_ENDPOINT" ] || [ -z "$DASHBOARD_BUCKET" ] || [ -z "$CF_DISTRIBUTION_ID" ]; then
  echo "ERROR: Could not parse required values from $CDK_OUTPUTS"
  echo "Contents:"
  cat "$CDK_OUTPUTS"
  exit 1
fi

echo "API endpoint:        $API_ENDPOINT"
echo "Dashboard bucket:    s3://$DASHBOARD_BUCKET"
echo "CloudFront ID:       $CF_DISTRIBUTION_ID"
echo "Dashboard URL:       https://$CF_DOMAIN"
echo ""

# ── Step 2: Install npm dependencies ─────────────────────────────────
echo "[1/4] Installing npm dependencies..."
cd "$DASHBOARD_DIR"
npm install --silent

# ── Step 3: Build React app ───────────────────────────────────────────
echo "[2/4] Building React app (REACT_APP_API_URL=$API_ENDPOINT)..."
# REACT_APP_API_URL is baked into the bundle at build time.
# create-react-app replaces process.env.REACT_APP_API_URL with the literal string.
REACT_APP_API_URL="$API_ENDPOINT" npm run build

echo "     Build complete. Bundle sizes:"
du -sh build/static/js/*.js 2>/dev/null | sort -rh | head -3

# ── Step 4: Sync to S3 ────────────────────────────────────────────────
echo "[3/4] Uploading to s3://$DASHBOARD_BUCKET..."
aws s3 sync build/ "s3://$DASHBOARD_BUCKET/" \
  --delete \
  --cache-control "public,max-age=31536000,immutable" \
  --exclude "*.html" \
  --sse AES256

# HTML files: short cache (no content hash in name, so must be re-fetchable)
# JS/CSS/images: long cache (filenames contain content hash, e.g. main.abc123.js)
aws s3 sync build/ "s3://$DASHBOARD_BUCKET/" \
  --exclude "*" \
  --include "*.html" \
  --cache-control "public,max-age=0,must-revalidate" \
  --content-type "text/html; charset=utf-8" \
  --sse AES256

# ── Step 5: CloudFront invalidation ──────────────────────────────────
echo "[4/4] Invalidating CloudFront cache..."
INVALIDATION_ID=$(aws cloudfront create-invalidation \
  --distribution-id "$CF_DISTRIBUTION_ID" \
  --paths "/*" \
  --query 'Invalidation.Id' \
  --output text)

echo "     Invalidation ID: $INVALIDATION_ID"
echo "     Waiting for propagation (~30-60 seconds)..."

# Wait for invalidation to complete before printing the URL
aws cloudfront wait invalidation-completed \
  --distribution-id "$CF_DISTRIBUTION_ID" \
  --id "$INVALIDATION_ID" || true  # non-fatal: URL works before wait completes

echo ""
echo "================================================================"
echo " Dashboard deployed!"
echo " URL: https://$CF_DOMAIN"
echo ""
echo " The dashboard polls the API every 5 seconds."
echo " Click 'Generate Orders' to start data flowing through the pipeline."
echo "================================================================"
