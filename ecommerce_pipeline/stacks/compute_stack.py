"""
ComputeStack — Lambda Functions and IAM Roles

WHAT PROBLEM DOES LAMBDA SOLVE?
    Traditional compute: provision a server, install a runtime, deploy code,
    pay 24/7 whether or not traffic is happening, manage scaling, patches, OS.

    Lambda: upload a zip, define a handler function, pay ONLY per invocation
    and duration. AWS manages all infrastructure. Scales from 0 to 10,000
    concurrent invocations automatically.

    The Lambda execution model:
        1. Event triggers Lambda (Kinesis record, API Gateway request, schedule)
        2. AWS provisions an execution environment (microVM, ~100ms cold start)
        3. Your handler function runs (max 15 minutes)
        4. Environment is "frozen" but kept warm for ~5-15 minutes for reuse
        5. If no new invocations, environment is discarded

    Cold start: the latency (~100-500ms) when AWS provisions a new environment.
    Warm reuse: subsequent invocations on the same environment are fast (~1ms).
    This is why you put DB connection setup OUTSIDE the handler function —
    it gets reused across warm invocations.

IAM ROLES FOR LAMBDA:
    Every Lambda function has an IAM execution role — an identity that AWS
    uses to authorize what the function can do to other AWS services.

    Principle of least privilege: give each function ONLY the permissions it
    needs for its specific job. Our data generator only needs Kinesis PutRecord
    — not S3 access, not DynamoDB access, not RDS access.

    Why? Blast radius reduction. If a vulnerability in the data generator
    is exploited and an attacker runs arbitrary code, they can only do what
    the role allows. If the role has AdminAccess, they own your entire account.

LAMBDA IN A VPC:
    By default, Lambda runs outside your VPC (in AWS-managed infrastructure).
    To connect to RDS (which is in your private VPC), Lambda must be placed
    inside the VPC too.

    The downside: VPC Lambda has longer cold starts (~500ms extra) because AWS
    must attach an elastic network interface (ENI). AWS improved this in 2020
    with a shared ENI model — cold starts are now much better, but still exist.

    Trade-off: VPC Lambda is required for RDS access, but adds latency and
    complexity. If your Lambda doesn't need VPC resources (just S3, DynamoDB,
    Kinesis — all accessible via VPC endpoints or from outside VPC), prefer
    non-VPC Lambda for simplicity.

    In our design:
        data_generator_fn: outside VPC (only writes to Kinesis — public endpoint)
        stream_processor_fn: inside VPC (writes to S3, DynamoDB, RDS)
        api_handler_fn: outside VPC (reads from DynamoDB — public endpoint)
"""

import aws_cdk as cdk
from aws_cdk import (
    aws_lambda as lambda_,
    aws_lambda_event_sources as lambda_event_sources,
    aws_iam as iam,
    aws_ec2 as ec2,
    aws_s3 as s3,
    aws_dynamodb as dynamodb,
    aws_kinesis as kinesis,
    aws_secretsmanager as secretsmanager,
)
from constructs import Construct


class ComputeStack(cdk.Stack):

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        vpc: ec2.Vpc,
        lambda_security_group: ec2.SecurityGroup,
        raw_bucket: s3.Bucket,
        processed_bucket: s3.Bucket,
        kpis_table: dynamodb.Table,
        stream: kinesis.Stream,
        db_secret: secretsmanager.Secret,
        **kwargs,
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # -------------------------------------------------------------------
        # SHARED LAMBDA LAYER — Python dependencies
        # -------------------------------------------------------------------
        # A Lambda Layer is a zip file containing shared code or dependencies
        # that multiple functions can reference. Instead of bundling psycopg2,
        # pandas, and faker into every function zip, we package them once.
        #
        # Benefits:
        #   • Smaller function packages (faster deploy, faster cold start)
        #   • Single update point for shared libraries
        #   • Can be shared across Lambda functions and even accounts
        #
        # The layer content must be structured as:
        #   python/lib/python3.11/site-packages/<library>/
        # CDK's Code.from_asset packages whatever directory you point it at.
        # For production: use a build process (Docker) to compile native deps.
        # -------------------------------------------------------------------
        deps_layer = lambda_.LayerVersion(
            self, "DepsLayer",
            code=lambda_.Code.from_asset("lambda_layers/dependencies"),
            compatible_runtimes=[lambda_.Runtime.PYTHON_3_11],
            description="psycopg2-binary, pandas, faker shared layer",
        )

        # -------------------------------------------------------------------
        # COMMON LAMBDA ENVIRONMENT VARIABLES
        # -------------------------------------------------------------------
        common_env = {
            "STREAM_NAME": stream.stream_name,
            "RAW_BUCKET": raw_bucket.bucket_name,
            "PROCESSED_BUCKET": processed_bucket.bucket_name,
            "KPIS_TABLE": kpis_table.table_name,
            "DB_SECRET_ARN": db_secret.secret_arn,
            # Note: DB_SECRET_ARN is NOT a secret itself — it's just a
            # reference (like a name). The actual secret value is retrieved
            # at runtime via the Secrets Manager API. This is safe to put
            # in environment variables.
        }

        # -------------------------------------------------------------------
        # DATA GENERATOR LAMBDA
        # -------------------------------------------------------------------
        # Purpose: generates fake e-commerce orders and pushes them to Kinesis.
        # Triggered by: API Gateway (on-demand for demos) and EventBridge schedule.
        #
        # NOT in VPC: only needs Kinesis (public AWS endpoint), no VPC resources.
        # Putting it outside the VPC avoids cold start overhead.
        #
        # timeout=Duration.seconds(30): generating 100 orders and writing to
        # Kinesis in batches should complete in <5s. 30s is ample headroom.
        #
        # memory_size=256: Lambda is billed by GB-second.
        #   256MB × 30s = 7.68 GB-seconds per invocation
        #   1M invocations × 7.68 GB-s × $0.0000166667/GB-s = $0.128
        #   For a demo, the free tier (1M requests + 400K GB-seconds/month) covers this.
        # -------------------------------------------------------------------
        self.data_generator_fn = lambda_.Function(
            self, "DataGeneratorFn",
            function_name="ecommerce-data-generator",
            runtime=lambda_.Runtime.PYTHON_3_11,
            handler="data_generator.handler",
            code=lambda_.Code.from_asset("lambda_functions/data_generator"),
            layers=[deps_layer],
            timeout=cdk.Duration.seconds(30),
            memory_size=256,
            environment=common_env,
            description="Generates fake e-commerce orders and writes to Kinesis",
        )

        # Grant this function permission to write to Kinesis
        # grant_write() adds the IAM policy: kinesis:PutRecord + PutRecords
        # This is the "least privilege" pattern — only what it needs.
        stream.grant_write(self.data_generator_fn)

        # -------------------------------------------------------------------
        # STREAM PROCESSOR LAMBDA (in VPC for RDS access)
        # -------------------------------------------------------------------
        # Purpose: reads from Kinesis, writes raw JSON to S3, updates DynamoDB
        # KPIs, and persists order data to RDS PostgreSQL.
        #
        # In VPC: needs RDS access (private subnet, no public endpoint).
        # VPC placement requires: vpc, vpc_subnets, security_groups.
        #
        # timeout=Duration.seconds(300): Kinesis batch can have up to 10,000
        # records. Writing to S3 + RDS in a loop needs more time. 5 minutes.
        #
        # reserved_concurrent_executions: intentionally omitted on this account
        #   because the account concurrency limit is too low to reserve capacity.
        #   In production with a higher concurrency limit, set this to 5 to
        #   prevent RDS connection exhaustion (db.t3.micro max ~85 connections).
        #   The production fix is RDS Proxy (connection pooler) which removes
        #   the need for this blunt limit entirely.
        # -------------------------------------------------------------------
        self.stream_processor_fn = lambda_.Function(
            self, "StreamProcessorFn",
            function_name="ecommerce-stream-processor",
            runtime=lambda_.Runtime.PYTHON_3_11,
            handler="stream_processor.handler",
            code=lambda_.Code.from_asset("lambda_functions/stream_processor"),
            layers=[deps_layer],
            timeout=cdk.Duration.seconds(300),
            memory_size=512,
            environment=common_env,
            vpc=vpc,
            vpc_subnets=ec2.SubnetSelection(
                subnet_type=ec2.SubnetType.PRIVATE_WITH_EGRESS,
            ),
            security_groups=[lambda_security_group],
            description="Processes Kinesis records: S3 raw dump + DynamoDB KPIs + RDS",
        )

        # Grant permissions via CDK helper methods (each adds specific IAM policy)
        stream.grant_read(self.stream_processor_fn)
        raw_bucket.grant_write(self.stream_processor_fn)
        processed_bucket.grant_write(self.stream_processor_fn)
        kpis_table.grant_write_data(self.stream_processor_fn)
        db_secret.grant_read(self.stream_processor_fn)

        # -------------------------------------------------------------------
        # KINESIS EVENT SOURCE MAPPING
        # -------------------------------------------------------------------
        # This tells Lambda to poll our Kinesis stream and invoke
        # stream_processor_fn when records arrive. Lambda manages the polling
        # — you don't need to write polling code.
        #
        # batch_size=100: Lambda receives up to 100 records per invocation.
        #   Trade-off: larger batch = more efficient (fewer Lambda calls) but
        #   if processing fails, the entire batch must be retried.
        #   For RDS inserts, batch=100 is reasonable — bulk insert is efficient.
        #
        # starting_position=TRIM_HORIZON: start consuming from the OLDEST
        #   available record in the stream (not just new records).
        #   LATEST would start from new records only — useful for production
        #   where you don't want to reprocess historical data on new deploys.
        #   For learning: TRIM_HORIZON lets you replay existing records.
        #
        # bisect_batch_on_error=True: if a batch of 100 records fails,
        #   Lambda splits it in half and retries each half. This helps isolate
        #   the specific record causing the error instead of being stuck forever.
        #
        # retry_attempts=2: retry a failed batch up to 2 more times before
        #   sending to the on_failure destination (e.g., SQS dead letter queue).
        # -------------------------------------------------------------------
        self.stream_processor_fn.add_event_source(
            lambda_event_sources.KinesisEventSource(
                stream,
                batch_size=100,
                starting_position=lambda_.StartingPosition.TRIM_HORIZON,
                bisect_batch_on_error=True,
                retry_attempts=2,
                # report_batch_item_failures: return partial success.
                # Without this, if 1 of 100 records fails, all 100 are retried.
                # With this, you return which record IDs failed; only those retry.
                report_batch_item_failures=True,
            )
        )

        # -------------------------------------------------------------------
        # API HANDLER LAMBDA (not in VPC — reads only from DynamoDB)
        # -------------------------------------------------------------------
        # Purpose: responds to API Gateway requests with live KPI data from
        # DynamoDB. No RDS access needed — just DynamoDB (public endpoint).
        #
        # timeout=Duration.seconds(10): API Gateway has a hard 29-second limit.
        #   DynamoDB reads are <10ms typically, so 10s is very generous.
        #   Tight timeouts force fast APIs.
        # -------------------------------------------------------------------
        self.api_handler_fn = lambda_.Function(
            self, "ApiHandlerFn",
            function_name="ecommerce-api-handler",
            runtime=lambda_.Runtime.PYTHON_3_11,
            handler="api_handler.handler",
            code=lambda_.Code.from_asset("lambda_functions/api_handler"),
            layers=[deps_layer],
            timeout=cdk.Duration.seconds(10),
            memory_size=128,
            environment=common_env,
            description="API handler: returns live KPIs from DynamoDB",
        )

        kpis_table.grant_read_data(self.api_handler_fn)

        # -------------------------------------------------------------------
        # OUTPUTS
        # -------------------------------------------------------------------
        cdk.CfnOutput(self, "DataGeneratorArn", value=self.data_generator_fn.function_arn)
        cdk.CfnOutput(self, "StreamProcessorArn", value=self.stream_processor_fn.function_arn)
        cdk.CfnOutput(self, "ApiHandlerArn", value=self.api_handler_fn.function_arn)
