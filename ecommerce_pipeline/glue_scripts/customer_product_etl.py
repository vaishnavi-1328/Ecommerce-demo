"""
Glue ETL Job — customer_product_etl.py
Syncs dimension tables (customers, products) from RDS to S3 Parquet.
=======================================================================

WHY SYNC RDS DIMENSIONS TO S3?
    Athena queries on S3 Parquet cannot JOIN directly with RDS tables.
    To answer "revenue by customer segment" you need:
        orders (in S3/Athena) JOIN customers (in RDS)

    Options:
        A) Copy dimension tables to S3 as Parquet → Athena JOINs both in S3.
           ✓ Fast Athena queries, no RDS load from analytics.
           ✗ Slight data latency (as stale as this job's schedule).

        B) Use Athena Federated Query to query RDS directly from Athena.
           ✓ Always fresh data.
           ✗ Adds RDS load from Athena; RDS connector Lambda costs extra.

        C) Use dbt to model in RDS, export to S3.
           ✓ SQL-first, version-controlled.
           ✗ Another tool to manage.

    We use Option A: daily sync of dimension tables.
    This is the "Kimball-style" dimension sync — the classic data warehouse pattern
    adapted for a cloud data lake (S3 + Athena replaces the warehouse).

RDS → S3 IN GLUE (JDBC source):
    Glue connects to RDS via JDBC (Java Database Connectivity).
    The Glue job runs on the same VPC as RDS (configured in glue_stack.py
    via connection settings), so no public endpoint needed.

    Alternative: AWS DMS (Database Migration Service) — a separate service
    designed for ongoing CDC (Change Data Capture). For a daily full refresh
    of small dimension tables, Glue JDBC is simpler and cheaper.

GLUE CONNECTION:
    In production, you'd register a Glue Connection in the Glue Catalog
    pointing to your RDS JDBC URL with credentials. For this job, we read
    the Secrets Manager secret directly (same pattern as Lambda).
"""

import json
import sys

import boto3
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, IntegerType, StringType

args = getResolvedOptions(
    sys.argv,
    ["JOB_NAME", "target_bucket", "db_secret_arn", "db_endpoint", "db_port"],
)

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

TARGET_BUCKET = args["target_bucket"]
DB_SECRET_ARN = args["db_secret_arn"]
DB_HOST = args["db_endpoint"]
DB_PORT = args["db_port"]


def get_jdbc_url_and_props() -> tuple[str, dict]:
    """
    Fetch credentials from Secrets Manager and build JDBC connection info.

    JDBC URL format for PostgreSQL:
        jdbc:postgresql://<host>:<port>/<dbname>?sslmode=require

    sslmode=require: RDS requires SSL for all connections. Without this,
    the JDBC driver may connect without encryption and fail RDS's SSL requirement.

    Properties dict: passed to spark.read.jdbc() separately from the URL.
    Putting password in properties (not URL) prevents it appearing in logs.
    """
    sm = boto3.client("secretsmanager")
    secret = json.loads(sm.get_secret_value(SecretId=DB_SECRET_ARN)["SecretString"])

    jdbc_url = f"jdbc:postgresql://{DB_HOST}:{DB_PORT}/ecommerce?sslmode=require"
    props = {
        "user": secret["username"],
        "password": secret["password"],
        "driver": "org.postgresql.Driver",
        # fetchsize: how many rows JDBC fetches per round-trip to RDS.
        # Default is 0 (fetches ALL rows at once — can OOM for large tables).
        # 10,000 rows per fetch is safe for our dimension sizes.
        "fetchsize": "10000",
    }
    return jdbc_url, props


def sync_table(jdbc_url: str, props: dict, table: str, target_path: str) -> int:
    """
    Read one RDS table via JDBC, write to S3 as Parquet (full refresh).

    FULL REFRESH vs INCREMENTAL for dimension tables:
        Customers: 1,000 rows — tiny, full refresh is instant and always correct.
        Products:  10 rows — trivially small.

        For large slowly-changing dimensions (millions of rows), use:
            JDBC with predicates: partition the JDBC read across multiple tasks
                spark.read.jdbc(url, table, column="id", lowerBound=0,
                                upperBound=1000000, numPartitions=10)
            Each Spark task reads a range of IDs concurrently — parallel JDBC reads.
    """
    df = spark.read.jdbc(url=jdbc_url, table=table, properties=props)
    row_count = df.count()
    print(f"  Read {row_count} rows from {table}")

    # Add ETL metadata
    df = df.withColumn("etl_synced_at", F.current_timestamp())

    # Full refresh: overwrite the entire table directory
    (
        df.write
        .mode("overwrite")
        .option("compression", "snappy")
        .parquet(f"s3://{TARGET_BUCKET}/{target_path}/")
    )
    print(f"  Written to s3://{TARGET_BUCKET}/{target_path}/")
    return row_count


print("Starting dimension sync job...")
jdbc_url, props = get_jdbc_url_and_props()

tables = [
    ("customers", "dimensions/customers"),
    ("products",  "dimensions/products"),
]

for rds_table, s3_path in tables:
    print(f"\nSyncing {rds_table}...")
    count = sync_table(jdbc_url, props, rds_table, s3_path)
    print(f"  Done: {count} rows")

print("\nDimension sync complete.")
job.commit()
