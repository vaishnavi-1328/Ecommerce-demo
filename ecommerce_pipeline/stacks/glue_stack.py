"""
GlueStack — Glue Database, Crawlers, ETL Jobs, EventBridge Schedule

WHAT PROBLEM DOES AWS GLUE SOLVE?
    The three hard problems in batch ETL:
        1. Schema discovery: "what columns does this JSON/CSV/Parquet have?"
        2. Data cataloging: "where is this data and what format is it in?"
        3. Transformation: "convert raw JSON to optimised Parquet with clean types"

    Glue handles all three:
        • Glue Catalog: a metadata store (Hive Metastore-compatible) that
          records database/table/column definitions for your data lake.
          Athena, EMR, Redshift Spectrum all read from the Glue Catalog.
        • Glue Crawlers: automated schema discovery — point a crawler at an
          S3 path, it samples the data and writes table definitions to the Catalog.
        • Glue Jobs: serverless PySpark (or Python Shell) for transformations.

GLUE DPU PRICING:
    ETL jobs: $0.44/DPU-hour. G.1X worker = 2 DPUs, minimum 2 workers.
    Minimum billing: 10 minutes per job run regardless of actual duration.
    Minimum cost per run: 2 workers × 2 DPU × (10/60 hr) × $0.44 = $0.29

    Crawlers: $0.44/DPU-hour, 2 DPU minimum, 10-minute minimum.
    Min cost per crawl: $0.15.

    For our pipeline: 1 ETL + 2 crawls per day = ~$0.73/day = ~$22/month.
    In production with TB+ data: switch to Spark on EMR (cheaper per DPU-hr).

GLUE vs EMR vs LAMBDA ETL:
    Lambda: max 15 min, 10GB /tmp, 10GB memory. Good for small files (<100MB).
    Glue:   managed Spark, auto-scaling, bookmarks, Catalog integration.
            Good for medium data (GB range), SQL+Python engineers.
    EMR:    self-managed Spark/Hadoop cluster. Full control, cheaper per DPU-hr.
            Good for large data (TB+), dedicated data engineering teams.

EVENTBRIDGE SCHEDULER:
    EventBridge Scheduler is a newer, more powerful replacement for EventBridge Rules
    with cron expressions. Key differences:
        Rules: trigger on events from AWS services (S3 upload, EC2 state change).
        Scheduler: trigger on time schedules only, higher precision, retry built-in.

    For our pipeline:
        6:00 UTC: Glue raw crawler (discover new S3 JSON partitions)
        6:30 UTC: Glue ETL job (JSON → Parquet)
        7:00 UTC: Glue processed crawler (register new Parquet in Catalog for Athena)

    This sequence ensures Athena always sees fresh processed data after 7:00 UTC.
"""

import aws_cdk as cdk
from aws_cdk import (
    aws_glue as glue,
    aws_iam as iam,
    aws_s3 as s3,
    aws_events as events,
    aws_events_targets as targets,
    aws_lambda as lambda_,
)
from constructs import Construct


class GlueStack(cdk.Stack):

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        raw_bucket: s3.Bucket,
        processed_bucket: s3.Bucket,
        scripts_bucket: s3.Bucket,
        **kwargs,
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # -------------------------------------------------------------------
        # GLUE IAM ROLE
        # -------------------------------------------------------------------
        glue_role = iam.Role(
            self, "GlueRole",
            role_name="ecommerce-glue-role",
            assumed_by=iam.ServicePrincipal("glue.amazonaws.com"),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name(
                    "service-role/AWSGlueServiceRole"
                ),
            ],
        )
        raw_bucket.grant_read(glue_role)
        processed_bucket.grant_read_write(glue_role)
        scripts_bucket.grant_read(glue_role)

        # Glue needs to write temp files during Spark jobs
        scripts_bucket.grant_write(glue_role)

        # -------------------------------------------------------------------
        # GLUE CATALOG DATABASE
        # -------------------------------------------------------------------
        # The Glue Data Catalog is a Hive Metastore-compatible metadata store.
        # "database" = namespace for table definitions. Data stays in S3.
        # Athena, EMR, Redshift Spectrum all share this one catalog.
        glue_db = glue.CfnDatabase(
            self, "GlueDatabase",
            catalog_id=cdk.Aws.ACCOUNT_ID,
            database_input=glue.CfnDatabase.DatabaseInputProperty(
                name="ecommerce_db",
                description="E-commerce data lake - raw and processed tables",
            ),
        )

        # -------------------------------------------------------------------
        # GLUE CRAWLER — raw JSON schema discovery
        # -------------------------------------------------------------------
        # Crawlers run on schedule, sample S3 files, infer schema, write to Catalog.
        # schedule: cron(Minutes Hours Day Month DayOfWeek Year)
        # Glue cron is non-standard — it requires 6 fields (standard cron has 5).
        # cron(0 6 * * ? *) = every day at 06:00 UTC (? = any day of week)
        #
        # recrawl_policy=CRAWL_NEW_FOLDERS_ONLY:
        #   First crawl: scans all S3 content under the path.
        #   Subsequent crawls: only looks at NEW S3 prefixes (new year/month/day folders).
        #   Why? With date-partitioned data, 99% of folders existed yesterday.
        #   Full recrawl is wasteful. CRAWL_NEW_FOLDERS_ONLY = cheap incremental crawl.
        #
        # schema_change_policy: what to do when the inferred schema changes.
        #   UPDATE_IN_DATABASE: add new columns, update changed types.
        #   DELETE_FROM_DATABASE vs LOG: if a column disappears, delete or just log.
        #   For evolving schemas: UPDATE_IN_DATABASE + LOG is safe (never delete columns).
        raw_crawler = glue.CfnCrawler(
            self, "RawDataCrawler",
            name="ecommerce-raw-crawler",
            role=glue_role.role_arn,
            database_name="ecommerce_db",
            targets=glue.CfnCrawler.TargetsProperty(
                s3_targets=[
                    glue.CfnCrawler.S3TargetProperty(
                        path=f"s3://{raw_bucket.bucket_name}/orders/",
                    ),
                ],
            ),
            schedule=glue.CfnCrawler.ScheduleProperty(
                schedule_expression="cron(0 6 * * ? *)",
            ),
            recrawl_policy=glue.CfnCrawler.RecrawlPolicyProperty(
                recrawl_behavior="CRAWL_NEW_FOLDERS_ONLY",
            ),
            # CRAWL_NEW_FOLDERS_ONLY only permits LOG for both behaviors —
            # AWS restricts UPDATE_IN_DATABASE to full-recrawl mode.
            schema_change_policy=glue.CfnCrawler.SchemaChangePolicyProperty(
                update_behavior="LOG",
                delete_behavior="LOG",
            ),
            # Table prefix: raw_ so raw JSON tables are named raw_orders
            # and don't collide with processed orders table.
            table_prefix="raw_",
            configuration=json_config({
                "Version": 1.0,
                "CrawlerOutput": {
                    "Partitions": {"AddOrUpdateBehavior": "InheritFromTable"},
                },
            }),
        )

        # Processed Parquet crawler
        processed_crawler = glue.CfnCrawler(
            self, "ProcessedDataCrawler",
            name="ecommerce-processed-crawler",
            role=glue_role.role_arn,
            database_name="ecommerce_db",
            targets=glue.CfnCrawler.TargetsProperty(
                s3_targets=[
                    glue.CfnCrawler.S3TargetProperty(
                        path=f"s3://{processed_bucket.bucket_name}/orders/",
                    ),
                    glue.CfnCrawler.S3TargetProperty(
                        path=f"s3://{processed_bucket.bucket_name}/dimensions/",
                    ),
                ],
            ),
            schedule=glue.CfnCrawler.ScheduleProperty(
                schedule_expression="cron(0 7 * * ? *)",
            ),
            recrawl_policy=glue.CfnCrawler.RecrawlPolicyProperty(
                recrawl_behavior="CRAWL_NEW_FOLDERS_ONLY",
            ),
            schema_change_policy=glue.CfnCrawler.SchemaChangePolicyProperty(
                update_behavior="LOG",
                delete_behavior="LOG",
            ),
        )

        # -------------------------------------------------------------------
        # GLUE ETL JOB — orders JSON → Parquet
        # -------------------------------------------------------------------
        # worker_type=G1X: 4 vCPU, 16GB RAM per worker.
        # number_of_workers=2: minimum for Glue Spark jobs (AWS requirement).
        # glue_version="4.0": Spark 3.3.0, Python 3.10.
        #   Always use latest — older versions have perf bugs and security issues.
        # timeout=60: kill the job if it runs >60 minutes. Safety net for infinite loops.
        #
        # default_arguments: passed as sys.argv to the Glue script.
        #   --job-bookmark-enable: track processed files, skip on re-runs.
        #   --enable-metrics: publish job metrics to CloudWatch (CPU, memory, records).
        #   --enable-continuous-cloudwatch-log: stream Spark logs to CloudWatch in real time.
        #     Without this: logs are only available AFTER the job finishes.
        #     With this: you can tail logs during a running job (like tail -f).
        #   --TempDir: Glue writes shuffle data and temp files here. Required.
        self.orders_etl_job = glue.CfnJob(
            self, "OrdersEtlJob",
            name="ecommerce-orders-etl",
            role=glue_role.role_arn,
            command=glue.CfnJob.JobCommandProperty(
                name="glueetl",
                python_version="3",
                script_location=f"s3://{scripts_bucket.bucket_name}/glue_scripts/orders_etl.py",
            ),
            glue_version="4.0",
            worker_type="G.1X",
            number_of_workers=2,
            timeout=60,
            max_retries=1,
            default_arguments={
                "--job-bookmark-enable":                "job-bookmark-enable",
                "--enable-metrics":                     "true",
                "--enable-continuous-cloudwatch-log":   "true",
                "--enable-job-insights":                "true",
                "--TempDir":                            f"s3://{scripts_bucket.bucket_name}/glue-temp/",
                "--source_bucket":                      raw_bucket.bucket_name,
                "--target_bucket":                      processed_bucket.bucket_name,
                # Glue 4.0 with Spark: these improve performance for small data
                "--conf": (
                    "spark.sql.adaptive.enabled=true "
                    "--conf spark.sql.adaptive.coalescePartitions.enabled=true"
                ),
            },
            description="Converts raw NDJSON orders to partitioned Parquet (Bronze to Silver)",
        )

        # -------------------------------------------------------------------
        # GLUE ETL JOB — dimension sync (RDS → S3)
        # -------------------------------------------------------------------
        # This job connects to RDS via JDBC from within the VPC.
        # Requires a Glue Connection (not configured here — see DEPLOY.md for
        # manual setup, or add a CfnConnection resource).
        # For simplicity: the job reads Secrets Manager directly (same as Lambda).
        self.dimension_etl_job = glue.CfnJob(
            self, "DimensionEtlJob",
            name="ecommerce-dimension-etl",
            role=glue_role.role_arn,
            command=glue.CfnJob.JobCommandProperty(
                name="glueetl",
                python_version="3",
                script_location=f"s3://{scripts_bucket.bucket_name}/glue_scripts/customer_product_etl.py",
            ),
            glue_version="4.0",
            worker_type="G.1X",
            number_of_workers=2,
            timeout=30,
            max_retries=1,
            default_arguments={
                "--job-bookmark-enable":                "job-bookmark-enable",
                "--enable-metrics":                     "true",
                "--enable-continuous-cloudwatch-log":   "true",
                "--TempDir":                            f"s3://{scripts_bucket.bucket_name}/glue-temp/",
                "--target_bucket":                      processed_bucket.bucket_name,
                # These args are overridden at job run time with actual RDS endpoint/secret.
                # Leaving placeholders here so the job definition is valid at deploy time.
                "--db_secret_arn":  "REPLACE_AT_RUNTIME",
                "--db_endpoint":    "REPLACE_AT_RUNTIME",
                "--db_port":        "5432",
            },
            description="Syncs customers and products from RDS PostgreSQL to S3 Parquet",
        )

        # -------------------------------------------------------------------
        # EVENTBRIDGE RULES — trigger ETL pipeline on a schedule
        # -------------------------------------------------------------------
        # EventBridge Rule with cron triggers Glue jobs automatically.
        # The pipeline runs every night:
        #   06:00 UTC: raw crawler (discover new JSON partitions)
        #   06:30 UTC: orders ETL (JSON → Parquet)
        #   07:00 UTC: processed crawler (register Parquet in Catalog for Athena)
        #
        # IMPORTANT: Glue jobs cannot be triggered directly by EventBridge.
        # EventBridge → Lambda → glue.start_job_run() is the standard pattern.
        # We use a small "Glue trigger" Lambda for this.
        #
        # Alternatively, use Glue Triggers (CfnTrigger) with SCHEDULED type.
        # We use EventBridge here because it's more observable (CloudWatch Events)
        # and more flexible (can add conditions, multiple targets).
        #
        # IAM role for EventBridge to invoke Lambda:
        eb_role = iam.Role(
            self, "EventBridgeGlueRole",
            assumed_by=iam.ServicePrincipal("scheduler.amazonaws.com"),
            description="Allows EventBridge Scheduler to start Glue jobs",
        )
        eb_role.add_to_policy(iam.PolicyStatement(
            actions=["glue:StartJobRun", "glue:StartCrawler"],
            resources=["*"],
        ))

        # Raw crawler trigger (06:00 UTC daily)
        events.Rule(
            self, "RawCrawlerSchedule",
            rule_name="ecommerce-raw-crawler-daily",
            description="Trigger Glue raw crawler daily at 06:00 UTC",
            schedule=events.Schedule.cron(
                hour="6", minute="0",
                month="*", week_day="*", year="*",
            ),
            targets=[
                # EventBridge can't start Glue crawlers directly via targets.
                # Using AwsApi target to call the Glue API directly.
                targets.AwsApi(
                    service="Glue",
                    action="startCrawler",
                    parameters={"Name": "ecommerce-raw-crawler"},
                    policy_statement=iam.PolicyStatement(
                        actions=["glue:StartCrawler"],
                        resources=["*"],
                    ),
                ),
            ],
        )

        # ETL job trigger (06:30 UTC daily — after crawler finishes)
        events.Rule(
            self, "EtlJobSchedule",
            rule_name="ecommerce-orders-etl-daily",
            description="Trigger orders ETL job daily at 06:30 UTC",
            schedule=events.Schedule.cron(
                hour="6", minute="30",
                month="*", week_day="*", year="*",
            ),
            targets=[
                targets.AwsApi(
                    service="Glue",
                    action="startJobRun",
                    parameters={
                        "JobName": "ecommerce-orders-etl",
                        "Arguments": {
                            "--source_bucket": raw_bucket.bucket_name,
                            "--target_bucket": processed_bucket.bucket_name,
                        },
                    },
                    policy_statement=iam.PolicyStatement(
                        actions=["glue:StartJobRun"],
                        resources=["*"],
                    ),
                ),
            ],
        )

        # Processed crawler trigger (07:00 UTC — after ETL writes Parquet)
        events.Rule(
            self, "ProcessedCrawlerSchedule",
            rule_name="ecommerce-processed-crawler-daily",
            description="Trigger Glue processed crawler daily at 07:00 UTC",
            schedule=events.Schedule.cron(
                hour="7", minute="0",
                month="*", week_day="*", year="*",
            ),
            targets=[
                targets.AwsApi(
                    service="Glue",
                    action="startCrawler",
                    parameters={"Name": "ecommerce-processed-crawler"},
                    policy_statement=iam.PolicyStatement(
                        actions=["glue:StartCrawler"],
                        resources=["*"],
                    ),
                ),
            ],
        )

        # -------------------------------------------------------------------
        # OUTPUTS
        # -------------------------------------------------------------------
        cdk.CfnOutput(self, "GlueDatabaseName", value="ecommerce_db")
        cdk.CfnOutput(self, "RawCrawlerName", value="ecommerce-raw-crawler")
        cdk.CfnOutput(self, "ProcessedCrawlerName", value="ecommerce-processed-crawler")
        cdk.CfnOutput(self, "OrdersEtlJobName", value="ecommerce-orders-etl")
        cdk.CfnOutput(self, "DimensionEtlJobName", value="ecommerce-dimension-etl")

        # LEARNING COMMANDS — run these after deploying to test the pipeline:
        # 1. Manually trigger ETL (skip waiting for the nightly schedule):
        #    aws glue start-job-run --job-name ecommerce-orders-etl \
        #      --arguments '{"--source_bucket":"<raw>","--target_bucket":"<processed>"}'
        #
        # 2. Watch job progress in real time:
        #    aws glue get-job-runs --job-name ecommerce-orders-etl \
        #      --query 'JobRuns[0].{Status:JobRunState,Duration:ExecutionTime}'
        #
        # 3. After ETL completes, run the processed crawler:
        #    aws glue start-crawler --name ecommerce-processed-crawler
        #
        # 4. Verify Athena can see the data:
        #    aws athena start-query-execution \
        #      --query-string 'SELECT COUNT(*) FROM ecommerce_db.orders' \
        #      --result-configuration 'OutputLocation=s3://<processed>/athena-results/'


def json_config(d: dict) -> str:
    """Convert a dict to JSON string for Glue CfnCrawler configuration."""
    import json
    return json.dumps(d)
