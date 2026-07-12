# CDK Deployment Guide — E-Commerce Pipeline

## One-Time Setup

```bash
# 1. Create and activate virtual environment
python -m venv .venv
source .venv/bin/activate          # macOS/Linux
# .venv\Scripts\activate.bat       # Windows

# 2. Install Python dependencies
pip install -r requirements.txt

# 3. Configure AWS credentials (if not already done)
aws configure
# AWS Access Key ID: <your key>
# AWS Secret Access Key: <your secret>
# Default region name: us-east-1
# Default output format: json

# 4. Bootstrap CDK (one-time per account/region)
# CDK bootstrap creates an S3 bucket and ECR repo that CDK uses to
# stage assets (Lambda zips, CloudFormation templates) before deploying.
# The bucket is named: cdk-hnb659fds-assets-<account>-<region>
cdk bootstrap aws://<ACCOUNT_ID>/us-east-1
```

## CDK Commands — With Explanations

### `cdk synth`
Converts your Python CDK code into raw CloudFormation JSON/YAML templates.
**Runs no AWS API calls, costs nothing, is always safe to run.**

```bash
cdk synth                          # synthesise all stacks
cdk synth NetworkingStack          # synthesise one stack
cdk synth --output cdk.out/       # default output directory

# After running, inspect what CDK generated:
cat cdk.out/NetworkingStack.template.json | python3 -m json.tool | head -100
```

What to look for in the generated CloudFormation:
- Find RDS: search for `AWS::RDS::DBInstance`
- Find Kinesis: search for `AWS::Kinesis::Stream`
- Find the security group rules: search for `AWS::EC2::SecurityGroupIngress`
- Notice how CDK generated `Ref:` and `Fn::GetAtt:` — these are cross-resource
  references resolved at deploy time by CloudFormation.

### `cdk diff`
Compares your local CDK code with what's currently deployed in AWS.
Shows exactly which resources will be added, modified, or destroyed.
**Run this before every deploy. It's your change preview.**

```bash
cdk diff                           # diff all stacks against deployed state
cdk diff NetworkingStack           # diff one stack
cdk diff --context key=value       # pass runtime context
```

Output legend:
- `[+]` — resource will be ADDED
- `[-]` — resource will be REMOVED (dangerous! check before proceeding)
- `[~]` — resource will be MODIFIED (check if it's a replacement or in-place update)
- `[!]` — resource will be REPLACED (delete + recreate, may cause downtime)

CloudFormation resource update types:
- `No interruption`: updated in-place (e.g., changing a Lambda env var)
- `Some interruption`: brief downtime (e.g., changing RDS instance class)
- `Replacement`: resource deleted and recreated (e.g., changing RDS engine version)
  ⚠ Replacement with deletion_protection=True = STACK STUCK. Always check.

### `cdk deploy`

```bash
cdk deploy --all                   # deploy all stacks in dependency order
cdk deploy NetworkingStack         # deploy one stack
cdk deploy NetworkingStack StorageStack  # deploy specific stacks
cdk deploy --all --require-approval never  # CI/CD mode (no prompts)
cdk deploy --all --outputs-file outputs.json  # save outputs to JSON file
```

**Deployment order**: CDK reads cross-stack dependencies (you passed `networking.vpc`
to `DatabaseStack`) and deploys stacks in the correct order automatically.

### `cdk destroy`

```bash
cdk destroy --all                  # destroy all stacks (reverse dependency order)
cdk destroy NetworkingStack        # destroy one stack
cdk destroy --all --force          # skip confirmation prompts
```

⚠ **What gets destroyed**: All resources with `removal_policy=DESTROY`.
Resources with `removal_policy=RETAIN` (the default for stateful resources)
are ORPHANED — they remain in AWS but are no longer managed by CDK.
We set DESTROY on everything for easy cleanup during learning.

### Stack Rollback
If a deployment fails partway through, CloudFormation automatically rolls back
the ENTIRE stack to its last known good state. This is the "atomic deployment"
guarantee — you never end up with half-deployed infrastructure.

To investigate a failed deployment:
```bash
# Check CloudFormation events to see which resource failed and why
aws cloudformation describe-stack-events \
  --stack-name NetworkingStack \
  --query 'StackEvents[?ResourceStatus==`CREATE_FAILED`]'
```

## CDK vs Terraform — Tradeoffs

| | CDK (Python) | Terraform (HCL) |
|---|---|---|
| Language | General-purpose (Python/TS/Java) | Domain-specific (HCL) |
| Logic | Full Python — loops, conditions, classes | Limited — for_each, count, locals |
| Provider | AWS-native (L2 constructs, grants) | Multi-cloud (AWS, GCP, Azure) |
| State | CloudFormation manages state | Terraform state file (complex) |
| Abstraction | L2/L3 constructs hide boilerplate | Everything explicit |
| Learning curve | Easier for Python devs | Standard in the industry |
| Ecosystem | AWS CDK constructs library | Vast public module registry |
| Drift detection | CloudFormation drift detection | `terraform plan` shows drift |

**Rule of thumb**:
- AWS-only team that knows Python → CDK
- Multi-cloud or "infrastructure as a team sport" → Terraform
- Most companies: Terraform for infrastructure, CDK for application teams

## CloudFormation Concepts

### What IS CloudFormation?
CloudFormation is AWS's native IaC service. You describe resources in JSON/YAML;
CloudFormation creates/updates/deletes them in the right order, tracking state.

CDK is a **compiler**: Python CDK code → CloudFormation JSON → deployed to AWS.
You write CDK; CloudFormation runs. You can always read the generated CF template
to understand exactly what CDK is doing.

### Stack Drift
Drift = difference between CloudFormation's recorded state and actual AWS state.
Cause: someone manually changed a resource in the AWS console or CLI.
Detect:
```bash
aws cloudformation detect-stack-drift --stack-name NetworkingStack
aws cloudformation describe-stack-resource-drifts --stack-name NetworkingStack \
  --stack-resource-drift-status MODIFIED
```
Fix: either import the manual change back into CloudFormation, or redeploy to
overwrite the manual change. Preventing drift = "nothing touches prod except CI/CD".

### AWS Organizations
Large companies manage dozens/hundreds of AWS accounts:
- Dev account: engineers experiment freely
- Staging account: pre-production testing  
- Production account: locked down, monitored
- Log archive account: centralised CloudTrail and CloudWatch logs
- Security account: GuardDuty, Security Hub, Config aggregated here

AWS Organizations manages all accounts from a root "management account".
Service Control Policies (SCPs) at the org level can DENY actions across all
child accounts (e.g., "no one can disable CloudTrail, ever").

For learning: use a single personal AWS account. For your career: understand
that real data engineering happens in multi-account environments.

## Cost Estimate

| Service | Configuration | Monthly Cost |
|---------|--------------|--------------|
| Kinesis | 1 shard, provisioned | ~$11 |
| RDS PostgreSQL | db.t3.micro, 20GB gp2 | ~$13 (free tier: $0) |
| NAT Gateway | 1 gateway | ~$32 |
| Lambda | <1M invocations | ~$0 (free tier) |
| S3 | <50GB | ~$1 |
| DynamoDB | On-demand, low volume | ~$0 (free tier) |
| Glue | 2 crawls + 1 job/day | ~$3 |
| Athena | Ad-hoc queries, small data | ~$1 |
| CloudFront | Light traffic | ~$0 (free tier) |
| CloudWatch | Basic metrics + logs | ~$2 |
| **Total** | | **~$63/mo** (free tier: ~$20/mo) |

⚠ The NAT Gateway ($32/mo) dominates. For learning-only:
   Option A: delete it and test Lambda outside VPC (lose RDS access from Lambda).
   Option B: use a NAT Instance (t3.nano = $3/mo) instead of managed NAT GW.
   Option C: use AWS Systems Manager Session Manager to access RDS via bastion.
