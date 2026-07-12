#!/usr/bin/env python3
"""
E-Commerce Data Pipeline — CDK Application Entry Point

This file is the root of the CDK app. When you run `cdk synth` or
`cdk deploy`, CDK reads this file, instantiates every Stack you define
here, and converts each Stack into a separate CloudFormation template.

KEY CONCEPT — CDK App → Stacks → Constructs:
    App
    ├── NetworkingStack   (VPC, subnets, security groups)
    ├── StorageStack      (S3 buckets, DynamoDB)
    ├── DatabaseStack     (RDS PostgreSQL)
    ├── StreamingStack    (Kinesis)
    ├── ComputeStack      (Lambda, IAM)
    ├── GlueStack         (Glue DB, crawlers, jobs)
    ├── ApiStack          (API Gateway, CloudFront)
    └── MonitoringStack   (CloudWatch, alarms, budget)

Cross-stack references: when Stack B needs a resource from Stack A,
CDK automatically exports the value from Stack A's CloudFormation
template and imports it in Stack B. This is why stacks are passed
as constructor arguments below — CDK resolves the dependency graph
at synth time and deploys stacks in the correct order.
"""

import aws_cdk as cdk

from stacks.networking_stack import NetworkingStack
from stacks.storage_stack import StorageStack
from stacks.database_stack import DatabaseStack
from stacks.streaming_stack import StreamingStack
from stacks.compute_stack import ComputeStack
from stacks.glue_stack import GlueStack
from stacks.api_stack import ApiStack
from stacks.monitoring_stack import MonitoringStack

app = cdk.App()

# ---------------------------------------------------------------------------
# RESOURCE TAGS — applied to every resource in every stack
# ---------------------------------------------------------------------------
# Tags are key-value metadata attached to AWS resources. They show up in:
#   • Cost Explorer: filter your AWS bill by project/team/environment
#   • AWS Config: audit which resources belong to which project
#   • IAM policies: grant/deny access based on tag values (ABAC)
#   • Resource Groups: group resources for bulk operations
#
# Data engineering use-cases for tags:
#   1. Cost allocation: "how much did this pipeline cost this month?"
#   2. Governance: "which resources are in scope for GDPR?"
#   3. Automation: "shut down all resources tagged env=dev on weekends"
#
# cdk.Tags.of(app) applies to the entire App — every resource in every
# stack inherits these tags unless explicitly overridden.
# ---------------------------------------------------------------------------
cdk.Tags.of(app).add("project", "ecommerce-pipeline")
cdk.Tags.of(app).add("environment", "dev")
cdk.Tags.of(app).add("owner", "data-engineering")
cdk.Tags.of(app).add("cost-center", "learning")

# ---------------------------------------------------------------------------
# ENV CONFIG
# ---------------------------------------------------------------------------
# cdk.Environment pins the account + region so CDK can resolve
# account-specific values (e.g., availability zones) at synth time.
# Without this, CDK uses "environment-agnostic" mode and some constructs
# (like VPC.fromLookup) won't work.
env = cdk.Environment(
    account=app.account,   # reads AWS_ACCOUNT_ID or ~/.aws/credentials
    region=app.region,     # reads AWS_DEFAULT_REGION or ~/.aws/config
)

# ---------------------------------------------------------------------------
# STACK INSTANTIATION (dependency order matters)
# ---------------------------------------------------------------------------

networking = NetworkingStack(app, "NetworkingStack", env=env)

storage = StorageStack(app, "StorageStack", env=env)

database = DatabaseStack(
    app, "DatabaseStack",
    vpc=networking.vpc,
    rds_security_group=networking.rds_sg,
    env=env,
)

streaming = StreamingStack(app, "StreamingStack", env=env)

compute = ComputeStack(
    app, "ComputeStack",
    vpc=networking.vpc,
    lambda_security_group=networking.lambda_sg,
    raw_bucket=storage.raw_bucket,
    processed_bucket=storage.processed_bucket,
    kpis_table=storage.kpis_table,
    stream=streaming.stream,
    db_secret=database.db_secret,
    env=env,
)

glue = GlueStack(
    app, "GlueStack",
    raw_bucket=storage.raw_bucket,
    processed_bucket=storage.processed_bucket,
    scripts_bucket=storage.scripts_bucket,
    env=env,
)

api = ApiStack(
    app, "ApiStack",
    data_generator_fn=compute.data_generator_fn,
    api_handler_fn=compute.api_handler_fn,
    env=env,
)

monitoring = MonitoringStack(
    app, "MonitoringStack",
    stream=streaming.stream,
    raw_bucket=storage.raw_bucket,
    kpis_table=storage.kpis_table,
    data_generator_fn=compute.data_generator_fn,
    stream_processor_fn=compute.stream_processor_fn,
    env=env,
)

app.synth()
