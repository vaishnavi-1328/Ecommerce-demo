"""
StorageStack — S3 Buckets, Lifecycle Rules, DynamoDB

WHAT PROBLEM DOES S3 SOLVE?
    S3 (Simple Storage Service) is object storage — not a file system, not a
    database. It stores arbitrary blobs (JSON, Parquet, images, logs) addressed
    by bucket + key. It's the backbone of the AWS data lake pattern because:
        • Virtually unlimited storage (exabytes)
        • 11 nines durability (0.000000001% annual loss rate)
        • Cheap at rest ($0.023/GB/month for Standard)
        • Native integration with Glue, Athena, EMR, Redshift Spectrum
        • Decouples storage from compute (scale each independently)

S3 VERSIONING:
    When versioning is ON, S3 keeps every version of every object.
    PUT a new version of orders/2024-01-01.json → old version is preserved,
    not overwritten. You can restore it with GET ?versionId=...

    When does it help?
        • Accidental delete protection (delete creates a "delete marker", old
          versions still exist — you can undelete)
        • Audit trail for compliance (GDPR, SOX — "show me what the data
          looked like on date X")
        • ETL re-runs — if Glue corrupts Parquet, restore the previous version
        • Multi-version processing — A/B test two versions of a pipeline

    Cost impact: every version is billed separately. Version raw data and
    processed data, but be careful with high-velocity streams (millions of
    objects × N versions = large bill). Lifecycle rules help manage this.

S3 GLACIER:
    S3 has multiple storage classes:
        Standard:           $0.023/GB/mo — frequent access, millisecond retrieval
        Standard-IA:        $0.0125/GB/mo — infrequent access, same retrieval speed
        Glacier Instant:    $0.004/GB/mo — quarterly access, millisecond retrieval
        Glacier Flexible:   $0.0036/GB/mo — annual access, 1-12hr retrieval
        Glacier Deep:       $0.00099/GB/mo — multi-year archive, 12-48hr retrieval

    Lifecycle rules automatically move objects between classes based on age.
    Pattern: hot data (0-30d) → warm (30-90d) → cold (90-365d) → delete/archive

DYNAMODB PAY_PER_REQUEST vs PROVISIONED:
    PROVISIONED: you pre-declare read/write capacity units (RCU/WCU).
        Good when: traffic is predictable, you've benchmarked your workload.
        Bad when: traffic spikes unpredictably (you pay for idle capacity).
        Price: ~$0.00013/RCU-hr, ~$0.00065/WCU-hr

    PAY_PER_REQUEST (on-demand): you pay per actual read/write operation.
        Good when: traffic is unpredictable, bursty, or light (like our demo).
        Bad when: steady high-volume workload (can be 6-7x more expensive than
        well-tuned provisioned).
        Price: $0.25 per million reads, $1.25 per million writes
        Free tier: 25 WCU + 25 RCU provisioned (doesn't apply to on-demand,
        but the free tier also gives you 200M requests/month on on-demand).

    For our live KPI updates during a demo: PAY_PER_REQUEST is perfect —
    maybe 100 writes per demo session = fractions of a cent.
"""

import aws_cdk as cdk
from aws_cdk import (
    aws_s3 as s3,
    aws_dynamodb as dynamodb,
)
from constructs import Construct


class StorageStack(cdk.Stack):

    def __init__(self, scope: Construct, construct_id: str, **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)

        account_id = cdk.Aws.ACCOUNT_ID   # resolved at deploy time, not synth

        # -------------------------------------------------------------------
        # HELPER: common bucket settings (encryption, block public access)
        # -------------------------------------------------------------------
        # We use server-side encryption with S3-managed keys (SSE-S3) by
        # default. For higher security (auditable key usage, BYOK), use
        # SSE-KMS — but that costs $1/key/month + $0.03/10K API calls.
        # SSE-S3 is free and sufficient for learning.
        #
        # block_public_access=BLOCK_ALL: S3 has had public exposure incidents
        # where engineers accidentally made buckets public. This setting
        # prevents that at the bucket level, overriding any future ACL mistake.
        # -------------------------------------------------------------------

        def _common_bucket_props():
            return dict(
                encryption=s3.BucketEncryption.S3_MANAGED,
                block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
                enforce_ssl=True,           # reject HTTP (non-HTTPS) requests
                removal_policy=cdk.RemovalPolicy.DESTROY,  # delete on cdk destroy
                auto_delete_objects=True,   # empty bucket before deleting
            )

        # -------------------------------------------------------------------
        # RAW BUCKET — stores raw JSON events from Kinesis Lambda consumer
        # -------------------------------------------------------------------
        # Versioning ON: if a Kinesis batch is processed twice (Lambda retried),
        # we can see both writes and investigate.
        #
        # Lifecycle rules:
        #   After 90 days: raw JSON is already in Parquet — move to Glacier
        #   After 365 days: delete (GDPR right-to-erasure, also cost control)
        # -------------------------------------------------------------------
        self.raw_bucket = s3.Bucket(
            self, "RawBucket",
            bucket_name=cdk.Fn.sub(
                "ecommerce-raw-${AWS::AccountId}-${AWS::Region}"
            ),
            versioned=True,
            lifecycle_rules=[
                s3.LifecycleRule(
                    id="RawToGlacier",
                    enabled=True,
                    transitions=[
                        s3.Transition(
                            storage_class=s3.StorageClass.GLACIER,
                            transition_after=cdk.Duration.days(90),
                        ),
                    ],
                    expiration=cdk.Duration.days(365),
                    # Also expire non-current versions (old versioned objects)
                    noncurrent_version_expiration=cdk.Duration.days(30),
                ),
            ],
            **_common_bucket_props(),
        )

        # -------------------------------------------------------------------
        # PROCESSED BUCKET — stores Parquet output from Glue ETL jobs
        # -------------------------------------------------------------------
        # Partitioned by: year/month/day so Athena can prune partitions
        # and scan only the data it needs (partition pruning = huge cost savings
        # on Athena which charges $5/TB scanned).
        #
        # Versioning ON: so we can re-run Glue jobs and roll back bad ETL.
        # -------------------------------------------------------------------
        self.processed_bucket = s3.Bucket(
            self, "ProcessedBucket",
            bucket_name=cdk.Fn.sub(
                "ecommerce-processed-${AWS::AccountId}-${AWS::Region}"
            ),
            versioned=True,
            lifecycle_rules=[
                s3.LifecycleRule(
                    id="ProcessedToGlacierInstant",
                    enabled=True,
                    transitions=[
                        s3.Transition(
                            storage_class=s3.StorageClass.GLACIER_INSTANT_RETRIEVAL,
                            transition_after=cdk.Duration.days(90),
                        ),
                        s3.Transition(
                            storage_class=s3.StorageClass.DEEP_ARCHIVE,
                            transition_after=cdk.Duration.days(365),
                        ),
                    ],
                    noncurrent_version_expiration=cdk.Duration.days(30),
                ),
            ],
            **_common_bucket_props(),
        )

        # -------------------------------------------------------------------
        # GLUE SCRIPTS BUCKET — stores Python ETL scripts uploaded to Glue
        # -------------------------------------------------------------------
        # Glue jobs run Python/Spark scripts stored in S3. When you start a
        # Glue job, you pass the S3 path to the script; Glue workers download
        # and execute it. This bucket holds those scripts.
        #
        # No versioning needed — scripts are in git, S3 is just a deploy target.
        # No lifecycle rule — scripts are tiny, cost is negligible.
        # -------------------------------------------------------------------
        self.scripts_bucket = s3.Bucket(
            self, "GlueScriptsBucket",
            bucket_name=cdk.Fn.sub(
                "ecommerce-glue-scripts-${AWS::AccountId}-${AWS::Region}"
            ),
            versioned=False,
            **_common_bucket_props(),
        )



        # -------------------------------------------------------------------
        # DYNAMODB TABLE — live KPIs for the dashboard
        # -------------------------------------------------------------------
        # Schema design for DynamoDB is critical — you must understand your
        # access patterns BEFORE designing the table. DynamoDB is NoSQL:
        # it has no JOINs, no schema enforcement, and queries must use the key.
        #
        # Our access patterns:
        #   WRITE: put_item(metric_name="total_orders", timestamp="2024-01-01T...", value=42)
        #   READ:  query(metric_name="total_orders") → get all timestamps for that metric
        #          get_item(metric_name="total_orders", timestamp="2024-01-01T...") → exact point
        #          query(metric_name="revenue_today") → scan last N minutes
        #
        # Partition key (metric_name): DynamoDB hashes this to decide which
        #   physical partition stores the item. All items with the same partition
        #   key are stored together — efficient for reading one metric's history.
        #
        # Sort key (timestamp): within a partition, items are sorted by this key.
        #   Enables range queries: "give me all revenue_today values after 14:00".
        #   DynamoDB supports begins_with, between, >, < on sort keys.
        #
        # BILLING_MODE.PAY_PER_REQUEST: no capacity planning needed.
        # Free tier: 25 WCU + 25 RCU provisioned free forever, but that applies
        # to provisioned mode. On-demand: 200M requests free in first 12 months.
        # -------------------------------------------------------------------
        self.kpis_table = dynamodb.Table(
            self, "LiveKpisTable",
            table_name="live_kpis",
            partition_key=dynamodb.Attribute(
                name="metric_name",
                type=dynamodb.AttributeType.STRING,
            ),
            sort_key=dynamodb.Attribute(
                name="timestamp",
                type=dynamodb.AttributeType.STRING,
            ),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            # TTL: automatically delete old KPI records after 7 days
            # TTL is free — DynamoDB deletes items asynchronously.
            # This is critical: without TTL, KPI history grows forever.
            time_to_live_attribute="ttl",
            # Point-in-time recovery: 35-day rolling backup, $0.20/GB/month
            # Disabled here to save cost; enable in production.
            point_in_time_recovery=False,
            removal_policy=cdk.RemovalPolicy.DESTROY,
        )

        # -------------------------------------------------------------------
        # OUTPUTS
        # -------------------------------------------------------------------
        cdk.CfnOutput(self, "RawBucketName", value=self.raw_bucket.bucket_name)
        cdk.CfnOutput(self, "ProcessedBucketName", value=self.processed_bucket.bucket_name)
        cdk.CfnOutput(self, "ScriptsBucketName", value=self.scripts_bucket.bucket_name)
        cdk.CfnOutput(self, "KpisTableName", value=self.kpis_table.table_name)
        cdk.CfnOutput(self, "KpisTableArn", value=self.kpis_table.table_arn)
