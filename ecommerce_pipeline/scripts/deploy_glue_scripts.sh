#!/bin/bash
# deploy_glue_scripts.sh — Upload Glue ETL scripts to S3
# =========================================================
#
# WHY THIS SCRIPT EXISTS:
#   Glue job scripts live in S3, not inside a CDK zip.
#   The CDK GlueStack references the S3 path of the script:
#       script_location = "s3://ecommerce-glue-scripts-.../glue_scripts/orders_etl.py"
#
#   But CDK doesn't upload the Python file to S3 automatically
#   (unlike Lambda where Code.from_asset() does that).
#   We upload explicitly with this script.
#
#   In a CI/CD pipeline (GitHub Actions), this script would run
#   after 'cdk deploy GlueStack' and before triggering the first job.
#
# REQUIREMENTS:
#   - AWS CLI configured (aws configure)
#   - CDK deployed (GlueStack must be up so the S3 bucket exists)
#
# USAGE:
#   chmod +x scripts/deploy_glue_scripts.sh
#   ./scripts/deploy_glue_scripts.sh

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
GLUE_SCRIPTS_DIR="$PROJECT_DIR/glue_scripts"

# Get account ID and region from AWS CLI (avoids hardcoding)
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
REGION=$(aws configure get region || echo "us-east-1")
SCRIPTS_BUCKET="ecommerce-glue-scripts-${ACCOUNT_ID}-${REGION}"

echo "Uploading Glue scripts to s3://${SCRIPTS_BUCKET}/glue_scripts/"
echo "Account: $ACCOUNT_ID | Region: $REGION"
echo ""

# Upload all .py files from glue_scripts directory
for script in "$GLUE_SCRIPTS_DIR"/*.py; do
    filename=$(basename "$script")
    echo "  Uploading: $filename"
    aws s3 cp "$script" "s3://${SCRIPTS_BUCKET}/glue_scripts/$filename" \
        --sse AES256 \
        --content-type "text/x-python"
done

echo ""
echo "Scripts uploaded. Verify:"
aws s3 ls "s3://${SCRIPTS_BUCKET}/glue_scripts/"

echo ""
echo "To run the ETL job now:"
echo "  aws glue start-job-run --job-name ecommerce-orders-etl \\"
echo "    --arguments '{\"--source_bucket\":\"ecommerce-raw-${ACCOUNT_ID}-${REGION}\",\"--target_bucket\":\"ecommerce-processed-${ACCOUNT_ID}-${REGION}\"}'"
echo ""
echo "To monitor the job:"
echo "  aws glue get-job-runs --job-name ecommerce-orders-etl \\"
echo "    --query 'JobRuns[0].{Status:JobRunState,Duration:ExecutionTime,Error:ErrorMessage}'"
