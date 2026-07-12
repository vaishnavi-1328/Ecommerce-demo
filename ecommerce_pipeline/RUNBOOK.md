# End-to-End Deploy Runbook
# E-Commerce Data Pipeline

This is the exact sequence to go from zero to a live, running pipeline.
Run every command in order. Each section explains WHY, not just what.

---

## Prerequisites

```bash
# Check you have all required tools
python3 --version          # need 3.11+
node --version             # need 18+
npm --version
aws --version              # AWS CLI v2
docker --version           # for building Lambda layer
jq --version               # for parsing CDK outputs
cdk --version              # aws-cdk v2 (npm install -g aws-cdk)

# Authenticate with AWS
aws sts get-caller-identity  # should print your Account ID + ARN
# If this fails: run `aws configure` with your access key + secret key
```

---

## Phase 1: One-Time Setup (10 minutes)

```bash
cd /Users/vaishnavis/Desktop/e-commerce/ecommerce_pipeline

# 1a. Create and activate Python virtual environment
python3 -m venv .venv
source .venv/bin/activate

# 1b. Install CDK Python dependencies
pip install -r requirements.txt

# 1c. Bootstrap CDK (one-time per AWS account + region)
# Creates an S3 bucket CDK uses to store CloudFormation assets.
# The bucket is named: cdk-hnb659fds-assets-<account>-<region>
# WHY: CDK needs somewhere to upload Lambda zips and Glue scripts
#      before CloudFormation can reference them.
cdk bootstrap
# Expected output: ✅ Environment aws://<ACCOUNT>/us-east-1 bootstrapped.

# 1d. Build the Lambda layer (Python packages compiled for Amazon Linux)
# WHY: psycopg2, pandas are native C extensions. Compiled on Mac ≠ Lambda.
#      Docker builds them in the correct Linux x86_64 environment.
# REQUIRES: Docker running
chmod +x scripts/build_lambda_layer.sh
./scripts/build_lambda_layer.sh
# Expected: "Layer build complete. ~37MB"
# This creates: lambda_layers/dependencies/python/ with all packages inside.

# 1e. Run local tests (no AWS needed)
pip install pytest pandas faker
python -m pytest tests/ -v
# Expected: all tests pass. If any fail, fix before deploying.
```

---

## Phase 2: Deploy Infrastructure (20-30 minutes)

```bash
# 2a. Preview what will be created (zero cost, zero changes)
cdk synth        # generates CloudFormation JSON in cdk.out/
cdk diff         # shows [+] for every resource that will be created

# 2b. Deploy all stacks in dependency order
# CDK resolves the dependency graph and deploys in the right order:
#   NetworkingStack → StorageStack → DatabaseStack → StreamingStack
#   → ComputeStack → GlueStack → ApiStack → MonitoringStack
cdk deploy --all --outputs-file cdk-outputs.json --require-approval never
# --outputs-file: saves all CfnOutputs to JSON (used by deploy scripts)
# --require-approval never: skip "Do you want to deploy?" prompts (CI mode)
#
# EXPECTED DURATION:
#   NetworkingStack: ~3 min (VPC, NAT Gateway takes longest)
#   DatabaseStack:   ~8 min (RDS provisioning)
#   All others:      ~2 min each
#   Total:           ~20-30 minutes
#
# MONITOR PROGRESS:
#   AWS Console → CloudFormation → Stacks tab
#   Each stack shows: CREATE_IN_PROGRESS → CREATE_COMPLETE

# 2c. Verify the outputs file was created
cat cdk-outputs.json | python3 -m json.tool | head -40
# Should contain: ApiEndpoint, DashboardBucketName, CloudFrontDistributionId, etc.

# 2d. Set shell variables from outputs (used in later commands)
API_ENDPOINT=$(jq -r '.ApiStack.ApiEndpoint' cdk-outputs.json)
RAW_BUCKET=$(jq -r '.StorageStack.RawBucketName' cdk-outputs.json)
PROCESSED_BUCKET=$(jq -r '.StorageStack.ProcessedBucketName' cdk-outputs.json)
DB_ENDPOINT=$(jq -r '.DatabaseStack.DbEndpoint' cdk-outputs.json)
DB_SECRET_ARN=$(jq -r '.DatabaseStack.DbSecretArn' cdk-outputs.json)
echo "API: $API_ENDPOINT"
echo "Raw bucket: $RAW_BUCKET"
echo "DB endpoint: $DB_ENDPOINT"
```

---

## Phase 3: Bootstrap the Database (10 minutes)

```bash
# RDS is in a private subnet — not directly reachable from your laptop.
# We use SSM Session Manager to tunnel through a jump host.
#
# OPTION A: SSM Tunnel (recommended, no public EC2 needed)
#   Requires one small EC2 in the VPC with SSM Agent (add to ComputeStack if needed).
#   Terminal 1:
    aws ssm start-session \
      --target <EC2_INSTANCE_ID> \
      --document-name AWS-StartPortForwardingSessionToRemoteHost \
      --parameters "{\"host\":[\"$DB_ENDPOINT\"],\"portNumber\":[\"5432\"],\"localPortNumber\":[\"5433\"]}"
#   Terminal 2:
#     DB_HOST=127.0.0.1 DB_PORT=5433 python scripts/bootstrap_rds.py
#
# OPTION B: Temporary public access (learning only — remove after)
#   In AWS Console → RDS → ecommerce-db → Modify → Publicly accessible = Yes
#   Add your IP to the RDS security group: port 5432 from <your IP>/32
#   Then: DB_HOST=$DB_ENDPOINT DB_PORT=5432 python scripts/bootstrap_rds.py
#   Then: revert both changes!
#
# OPTION C: Run bootstrap SQL from Lambda (no network changes needed)
#   Invoke the stream processor with a special event to run schema SQL.
#   (Advanced — not implemented here, add as an exercise.)

# After running bootstrap_rds.py, verify tables exist:
# psql -h 127.0.0.1 -p 5433 -U postgres -d ecommerce -c "\dt"
# Should show: customers, products, orders, order_events
```

---

## Phase 4: Deploy Glue Scripts (2 minutes)

```bash
# Upload Python ETL scripts to S3 (Glue reads them from S3, not your laptop)
chmod +x scripts/deploy_glue_scripts.sh
./scripts/deploy_glue_scripts.sh
# Expected: uploads orders_etl.py + customer_product_etl.py to glue-scripts bucket

# Verify upload:
SCRIPTS_BUCKET=$(jq -r '.StorageStack.ScriptsBucketName' cdk-outputs.json)
aws s3 ls s3://$SCRIPTS_BUCKET/glue_scripts/
```

---

## Phase 5: Deploy the Dashboard (5 minutes)

```bash
# Build React app + sync to S3 + invalidate CloudFront
chmod +x scripts/deploy_dashboard.sh
./scripts/deploy_dashboard.sh
# Expected: prints the CloudFront URL at the end

# Open the dashboard
DASHBOARD_URL=$(jq -r '.ApiStack.DashboardUrl' cdk-outputs.json)
echo "Dashboard: $DASHBOARD_URL"
open "$DASHBOARD_URL"   # opens in browser on macOS
```

---

## Phase 6: Run the Live Pipeline Demo (the payoff)

```bash
# ── Step 1: Generate orders ───────────────────────────────────────────
# Call the API to generate 100 fake orders → Kinesis → Lambda → S3 + DynamoDB + RDS
curl -X POST "$API_ENDPOINT/generate" \
  -H "Content-Type: application/json" \
  -d '{"count": 100}'
# Expected: {"message": "Generated 100 orders", "kinesis_success": 100, ...}

# ── Step 2: Watch orders arrive in Kinesis ─────────────────────────────
aws kinesis get-shard-iterator \
  --stream-name ecommerce-orders-stream \
  --shard-id shardId-000000000000 \
  --shard-iterator-type TRIM_HORIZON \
  --query 'ShardIterator' --output text > /tmp/iterator.txt

aws kinesis get-records \
  --shard-iterator $(cat /tmp/iterator.txt) \
  --limit 5 \
  --query 'Records[*].Data' --output text | \
  while read -r b64; do echo $b64 | base64 -d; echo; done
# Expected: JSON order objects printed to terminal

# ── Step 3: Watch Lambda processing in CloudWatch Logs ─────────────────
aws logs tail /aws/lambda/ecommerce-stream-processor --follow
# Expected: "Wrote N records to s3://..." + "Updated N KPIs in DynamoDB"
# Ctrl+C to stop following

# ── Step 4: Verify raw data landed in S3 ──────────────────────────────
aws s3 ls s3://$RAW_BUCKET/orders/ --recursive | head -10
# Expected: dated prefixes like orders/year=2024/month=01/day=15/...

# ── Step 5: Check DynamoDB KPIs ────────────────────────────────────────
aws dynamodb scan --table-name live_kpis \
  --query 'Items[*].{metric:metric_name.S,value:value.N,ts:timestamp.S}' \
  --output table
# Expected: orders_today, revenue_today, status_confirmed, etc.

# ── Step 6: Run the Glue ETL job manually ─────────────────────────────
aws glue start-job-run \
  --job-name ecommerce-orders-etl \
  --arguments "{\"--source_bucket\":\"$RAW_BUCKET\",\"--target_bucket\":\"$PROCESSED_BUCKET\"}"

# Monitor the job (poll every 30s):
watch -n 30 "aws glue get-job-runs --job-name ecommerce-orders-etl \
  --query 'JobRuns[0].{Status:JobRunState,Duration:ExecutionTime,Error:ErrorMessage}'"
# Expected: RUNNING → SUCCEEDED (takes ~3-5 min for our small dataset)

# ── Step 7: Register partitions with Glue Crawler ─────────────────────
aws glue start-crawler --name ecommerce-processed-crawler
# Wait ~2 min for crawler to complete
aws glue get-crawler --name ecommerce-processed-crawler \
  --query 'Crawler.State' --output text
# Expected: READY (means it finished)

# ── Step 8: Query with Athena ──────────────────────────────────────────
# Set Athena output location (do this in Console → Athena → Settings first)
ATHENA_OUTPUT="s3://$PROCESSED_BUCKET/athena-results/"

aws athena start-query-execution \
  --query-string "SELECT COUNT(*) AS total_orders, ROUND(SUM(total_amount),2) AS revenue FROM ecommerce_db.orders" \
  --query-execution-context Database=ecommerce_db \
  --result-configuration "OutputLocation=$ATHENA_OUTPUT" \
  --query 'QueryExecutionId' --output text > /tmp/query_id.txt

# Wait ~3s then get results
sleep 5
aws athena get-query-results \
  --query-execution-id $(cat /tmp/query_id.txt) \
  --query 'ResultSet.Rows[*].Data[*].VarCharValue' \
  --output table
# Expected: [['total_orders', 'revenue'], ['100', '12543.22']]

# ── Step 9: Open the dashboard and show it live ───────────────────────
echo "Dashboard: $DASHBOARD_URL"
# Click "Generate Orders" button — watch KPIs update every 5 seconds
```

---

## Monitoring During the Demo

```bash
# CloudWatch Dashboard (open in browser):
REGION=$(aws configure get region)
echo "https://$REGION.console.aws.amazon.com/cloudwatch/home#dashboards:name=ecommerce-pipeline"

# Key metrics to show:
#   Lambda Invocations: rises when orders are generated
#   Lambda Errors: should stay at 0
#   Kinesis Iterator Age: should stay near 0ms (consumer keeping up)
#   Lambda Duration: p50/p95/p99 percentiles

# Tail stream processor logs during a live demo:
aws logs tail /aws/lambda/ecommerce-stream-processor --follow --format short
```

---

## Troubleshooting

### Lambda stream processor errors
```bash
# Check the most recent error
aws logs filter-log-events \
  --log-group-name /aws/lambda/ecommerce-stream-processor \
  --filter-pattern "ERROR" \
  --start-time $(date -d '1 hour ago' +%s000 2>/dev/null || date -v-1H +%s000) \
  --query 'events[*].message' --output text | tail -20
```

### Kinesis iterator age rising
```bash
# Check reserved concurrency (set to 5 in compute_stack.py)
aws lambda get-function-concurrency --function-name ecommerce-stream-processor
# If iterator age > 5min, temporarily increase reserved concurrency:
# aws lambda put-function-concurrency --function-name ecommerce-stream-processor --reserved-concurrent-executions 10
```

### RDS connection refused
```bash
# Check security group allows Lambda SG on port 5432
aws ec2 describe-security-groups \
  --filters Name=group-name,Values=*RDS* \
  --query 'SecurityGroups[*].IpPermissions'
```

### Glue job failing
```bash
# Get error message from most recent job run
aws glue get-job-runs --job-name ecommerce-orders-etl \
  --query 'JobRuns[0].{Status:JobRunState,Error:ErrorMessage,Duration:ExecutionTime}'
# Common causes:
#   - Script not uploaded to S3 (run deploy_glue_scripts.sh)
#   - IAM role missing permissions (check glue_stack.py role)
#   - Glue bookmark pointing past new data (reset: aws glue reset-job-bookmark --job-name ...)
```

### Athena "no data" or "table not found"
```bash
# Check if partitions are registered
aws glue get-partitions --database-name ecommerce_db --table-name orders \
  --query 'Partitions[*].Values' --output table
# If empty: run MSCK REPAIR TABLE in Athena, or start the processed crawler
```

---

## Teardown (when done learning)

```bash
# Destroy all AWS resources to stop billing
# Order: reverse of deploy (CDK handles this automatically)
cdk destroy --all --force

# Verify nothing remains (check the AWS Console):
# CloudFormation → Stacks → should show DELETE_COMPLETE for all 8 stacks
# RDS → should be gone (may take 5 min)
# Kinesis → should be gone
# NAT Gateway → should be gone (was the most expensive item: $32/mo)

# CDK bootstrap bucket is NOT deleted automatically.
# Delete it manually if you want a clean account:
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
REGION=$(aws configure get region)
aws s3 rb s3://cdk-hnb659fds-assets-$ACCOUNT-$REGION --force
```

---

## Cost Tracker

After deployment, check your actual spend:

```bash
# AWS Cost Explorer (yesterday's costs by service)
aws ce get-cost-and-usage \
  --time-period Start=$(date -d 'yesterday' +%Y-%m-%d 2>/dev/null || date -v-1d +%Y-%m-%d),End=$(date +%Y-%m-%d) \
  --granularity DAILY \
  --metrics BlendedCost \
  --group-by Type=DIMENSION,Key=SERVICE \
  --query 'ResultsByTime[0].Groups[*].{Service:Keys[0],Cost:Metrics.BlendedCost.Amount}' \
  --output table

# Budget alert will email you at 50% ($40) and 80% ($64) of $80 limit.
# (Configured in monitoring_stack.py)
```

---

## Interview Talking Points

For each AWS service, be ready to answer:
- **What specific problem does it solve in this pipeline?**
- **What's the alternative and why did you choose this?**
- **How does it cost you money and how did you control that?**
- **What would break at 100× the current scale and how would you fix it?**

Key numbers to memorise:
- Kinesis: 1 shard = 1MB/s write, 2MB/s read, $0.015/shard-hr
- Lambda: 1M requests + 400K GB-s free/month, then $0.20/1M + $0.0000166/GB-s
- Athena: $5/TB scanned, Parquet reduces this ~20× vs JSON
- DynamoDB: PAY_PER_REQUEST = $0.25/M reads, $1.25/M writes
- S3: $0.023/GB-month Standard, $0.0036/GB-month Glacier Flexible
- RDS db.t3.micro: ~$13/month (free tier eligible first 12 months)
- NAT Gateway: $32/month + $0.045/GB — the most expensive item
