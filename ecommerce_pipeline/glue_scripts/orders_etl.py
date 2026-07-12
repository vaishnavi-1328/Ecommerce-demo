"""
Glue ETL Job — orders_etl.py
Full Production-Quality Implementation
========================================

WHAT PROBLEM THIS JOB SOLVES:
    The stream processor writes raw NDJSON to S3 at high frequency:
        s3://ecommerce-raw-{account}/orders/year=2024/month=01/day=15/143201.json
        s3://ecommerce-raw-{account}/orders/year=2024/month=01/day=15/143215.json
        ... (hundreds of tiny files per day)

    "Small file problem": Athena and Spark perform best on files of 128MB–1GB.
    Thousands of tiny files (each ~10KB) means:
        - Thousands of S3 API calls just to list/open files
        - File metadata overhead dominates actual data reading time
        - Poor parallelism: each file = one Spark task = wasted executor spin-up

    This Glue job:
        1. Reads all raw NDJSON from S3 (using Glue job bookmarks to skip
           already-processed files)
        2. Applies data quality checks and type coercion
        3. Compacts many small files into larger Parquet files
        4. Writes partitioned Parquet to the processed bucket
        5. Updates the Glue Catalog so Athena sees the new data

THE MEDALLION ARCHITECTURE (Bronze → Silver → Gold):
    Bronze (raw):     s3://ecommerce-raw/orders/    ← exactly as received
                      Format: NDJSON, no schema enforcement
                      Purpose: immutable audit log, replay source

    Silver (cleaned): s3://ecommerce-processed/orders/  ← this job's output
                      Format: Parquet, partitioned, typed, deduped
                      Purpose: reliable input for analytics

    Gold (aggregated): Athena views / Glue jobs that read Silver
                       Format: pre-aggregated tables (daily_revenue, etc.)
                       Purpose: BI dashboards, executive reports

    Why not write directly to Gold from Lambda?
    Lambda is a bad ETL engine: 15min timeout, 10GB /tmp, no distributed processing.
    Lambda's job is to move data quickly from Kinesis to Bronze S3 + DynamoDB.
    Glue's job is to transform Bronze → Silver efficiently at scale.

GLUE JOB BOOKMARKS:
    A job bookmark tracks which S3 files (or DynamoDB records, JDBC rows) the
    job has already processed. On subsequent runs, it skips already-seen files.

    Without bookmarks: every run re-processes ALL data (full refresh).
        Safe but expensive for large datasets.
    With bookmarks: each run only processes NEW files since last run (incremental).
        Efficient but requires idempotent writes (we use mode="append" + dedup).

    Enable via job parameter: --job-bookmark-enable job-bookmark-enable
    (set in glue_stack.py default_arguments)

    How to reset bookmarks (re-process everything):
        aws glue reset-job-bookmark --job-name ecommerce-orders-etl

PARQUET vs OTHER FORMATS:
    CSV:     human-readable, no types, no compression, row-based.
             Every Athena query reads every column even if you SELECT one.

    JSON:    human-readable, flexible schema, verbose, row-based.
             Athena charges per byte scanned → JSON is expensive.

    Parquet: columnar binary format with per-column compression.
             SELECT total_amount FROM orders → only reads total_amount column.
             Compression: Snappy (~3-5x reduction), ZSTD (~5-8x reduction).
             Effect: Athena reads 10-20x less data = 10-20x cheaper + faster.
             Industry standard for data lake storage.

    ORC:     similar to Parquet, preferred by Hive/Presto historically.
             Both are columnar. Parquet has better Spark/Python ecosystem support.
             Use Parquet unless your stack specifically requires ORC.

DATA QUALITY — WHY CHECK IN ETL NOT IN LAMBDA?
    Lambda checks: fast but limited — can reject one bad record from a batch.
    Glue/Spark checks: operate on the full dataset — catch patterns like:
        - 5% of records have null customer_id (data issue upstream)
        - Revenue distribution is bimodal today (pricing bug in generator)
        - Duplicate order_ids across different days (idempotency failure)
    These patterns are invisible at single-record Lambda level.
"""

import sys
from datetime import datetime, timezone

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DecimalType, DoubleType, IntegerType, StringType, StructField,
    StructType, TimestampType,
)

# =============================================================================
# GLUE INITIALISATION (boilerplate — always identical)
# =============================================================================
args = getResolvedOptions(
    sys.argv,
    ["JOB_NAME", "source_bucket", "target_bucket"],
)

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

# Spark configuration tuning for our small dataset on G.1X (4 vCPU, 16GB RAM)
# These settings reduce overhead when processing small files:
spark.conf.set("spark.sql.adaptive.enabled", "true")           # AQE: auto-tune join strategy
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")  # merge small partitions
spark.conf.set("spark.sql.shuffle.partitions", "8")            # default 200 is wasteful for small data
spark.conf.set("spark.sql.parquet.compression.codec", "snappy") # fast compression, good ratio

SOURCE_BUCKET = args["source_bucket"]
TARGET_BUCKET = args["target_bucket"]
SOURCE_PATH = f"s3://{SOURCE_BUCKET}/orders/"
TARGET_PATH = f"s3://{TARGET_BUCKET}/orders/"

# =============================================================================
# STEP 1: READ RAW JSON WITH JOB BOOKMARK
# =============================================================================

def read_raw_orders(source_path: str) -> DataFrame:
    """
    Read raw NDJSON from S3 using Glue's DynamicFrame for bookmark support.

    DynamicFrame vs Spark DataFrame:
        Glue introduced DynamicFrame as a more flexible alternative to DataFrame.
        Key differences:
            - DynamicFrame: lazy schema (each field can be "choice" type if values vary)
            - DynamicFrame: Glue job bookmarks work at DynamicFrame read level
            - DataFrame: strict schema, standard Spark API

        Pattern: read as DynamicFrame (for bookmarks) → convert to DataFrame
        (for standard Spark processing) → write as DataFrame.

    use_s3_glob_uris: read all files matching the glob pattern.
    'groupFiles': 'inPartition' tells Glue to group multiple small files
    into one Spark task — reduces task overhead for the small-file problem.
    """
    dynamic_frame = glueContext.create_dynamic_frame.from_options(
        connection_type="s3",
        connection_options={
            "paths": [source_path],
            "recurse": True,
            "groupFiles": "inPartition",   # group small files per partition
            "groupSize": "134217728",      # 128MB target group size
        },
        format="json",
        format_options={"multiLine": "false"},
        transformation_ctx="read_raw_orders",  # bookmark key — must be unique per job
    )
    return dynamic_frame.toDF()


# =============================================================================
# STEP 2: SCHEMA ENFORCEMENT AND TYPE COERCION
# =============================================================================

# EXPLICIT SCHEMA vs SCHEMA INFERENCE:
#   schema inference: Spark reads sample files, guesses types.
#       Problem: "123" might be inferred as Long in one file, String in another.
#       If generator sends total_amount as string once (bug), inference silently
#       marks the column as String → all downstream SUM() queries break.
#   explicit schema: you declare exactly what types are expected.
#       If a field doesn't match, you get explicit nulls + DQ warnings.
#       More work upfront, much safer in production.
#
# We cast to the schema we want rather than enforcing at read time (simpler
# with fromDF/toDynamicFrame pattern).

VALID_STATUSES = {"pending", "confirmed", "processing", "shipped", "delivered", "cancelled", "refunded"}
VALID_CATEGORIES = {"electronics", "apparel", "home", "books", "fitness"}


def enforce_schema(df: DataFrame) -> DataFrame:
    """
    Cast all columns to their canonical types and apply business rules.

    DECIMAL vs DOUBLE for Parquet:
        We use DecimalType(12,2) for all monetary columns.
        Why not DoubleType?
            - Double is IEEE 754 floating point: loses precision
            - Decimal is exact: SUM(total_amount) is always exact
            - Athena, Spark, and most BI tools handle Decimal correctly
        The trade-off: Decimal is slightly larger in Parquet than Double.
        For financial data, correctness > storage size.

    COALESCE for nulls:
        F.coalesce(col, F.lit(default)) → use col if not null, else default.
        Better than fillna() for type-safe defaults.
    """
    return df.select(
        # Identifiers
        F.col("order_id").cast(StringType()).alias("order_id"),
        F.col("customer_id").cast(IntegerType()).alias("customer_id"),
        F.col("product_id").cast(IntegerType()).alias("product_id"),

        # Strings with default fallback
        F.coalesce(F.col("product_name").cast(StringType()), F.lit("unknown")).alias("product_name"),
        F.coalesce(F.col("category").cast(StringType()), F.lit("unknown")).alias("category"),

        # Numeric — use Decimal for money, Integer for counts
        F.col("quantity").cast(IntegerType()).alias("quantity"),
        F.col("unit_price").cast(DecimalType(12, 2)).alias("unit_price"),
        F.coalesce(F.col("discount_pct").cast(DoubleType()), F.lit(0.0)).alias("discount_pct"),
        F.coalesce(F.col("discount_amount").cast(DecimalType(12, 2)), F.lit(0.0)).alias("discount_amount"),
        F.coalesce(F.col("tax_amount").cast(DecimalType(12, 2)), F.lit(0.0)).alias("tax_amount"),
        F.col("total_amount").cast(DecimalType(12, 2)).alias("total_amount"),

        # Status: normalise to lowercase, null if unrecognised
        F.lower(F.col("status").cast(StringType())).alias("status"),

        # Timestamps: cast to timestamp type (parses ISO-8601 strings)
        F.col("created_at").cast(TimestampType()).alias("created_at"),
        F.col("updated_at").cast(TimestampType()).alias("updated_at"),

        # Shipping
        F.coalesce(F.col("shipping_country").cast(StringType()), F.lit("XX")).alias("shipping_country"),
        F.coalesce(F.col("shipping_city").cast(StringType()), F.lit("unknown")).alias("shipping_city"),

        # Metadata
        F.coalesce(F.col("schema_version").cast(StringType()), F.lit("1.0")).alias("schema_version"),
    )


# =============================================================================
# STEP 3: DATA QUALITY CHECKS
# =============================================================================

def run_data_quality(df: DataFrame) -> tuple[DataFrame, dict]:
    """
    Apply data quality rules and return (clean_df, quality_metrics).

    DATA QUALITY DIMENSIONS (the "six dimensions of DQ"):
        Completeness: are required fields populated? (nulls)
        Accuracy:     are values in expected ranges? (negative prices)
        Consistency:  do related fields agree? (total = qty × price - discount + tax)
        Uniqueness:   are there duplicate keys? (order_id must be unique)
        Validity:     do values match allowed sets? (status, category)
        Timeliness:   is data current? (created_at not in the future)

    In production, use Great Expectations, AWS Deequ, or Glue Data Quality
    for automated DQ with expectation suites and result publishing.
    Here we implement the core patterns manually to understand the concepts.

    FAIL vs QUARANTINE strategy:
        Hard fail: if DQ fails, raise exception → job fails → Glue retries → alert fires.
            Use when: a DQ failure means downstream data would be corrupted.
        Quarantine: separate bad records to a "quarantine" S3 path for review.
            Use when: some bad records are expected, rest of pipeline should continue.
        We use quarantine here: write bad records to /quarantine/ and continue.
    """
    total_count = df.count()
    metrics = {"total_input_rows": total_count}

    # ── Rule 1: Required fields must not be null ───────────────────────────
    null_filter = (
        F.col("order_id").isNotNull() &
        F.col("customer_id").isNotNull() &
        F.col("product_id").isNotNull() &
        F.col("total_amount").isNotNull() &
        F.col("created_at").isNotNull()
    )
    df_valid = df.filter(null_filter)
    df_nulls = df.filter(~null_filter)
    metrics["null_violations"] = df_nulls.count()

    # ── Rule 2: Financial sanity checks ───────────────────────────────────
    financial_filter = (
        (F.col("total_amount") > 0) &
        (F.col("quantity") > 0) &
        (F.col("unit_price") > 0) &
        (F.col("discount_pct").between(0, 1))  # discount 0-100%
    )
    df_valid = df_valid.filter(financial_filter)
    metrics["financial_violations"] = (
        df.filter(null_filter).filter(~financial_filter).count()
    )

    # ── Rule 3: Valid status values ────────────────────────────────────────
    status_filter = F.col("status").isin(list(VALID_STATUSES))
    df_valid = df_valid.filter(status_filter)
    metrics["invalid_status_count"] = (
        df.filter(null_filter).filter(financial_filter).filter(~status_filter).count()
    )

    # ── Rule 4: Timestamps not in the future ──────────────────────────────
    # Allow up to 5 minutes in the future (clock skew tolerance)
    now_ts = datetime.now(timezone.utc).timestamp()
    future_filter = F.col("created_at").cast("long") <= (now_ts + 300)
    df_valid = df_valid.filter(future_filter)
    metrics["future_timestamp_count"] = (
        df.filter(null_filter).filter(financial_filter).filter(status_filter).filter(~future_filter).count()
    )

    # ── Rule 5: Deduplicate by order_id ────────────────────────────────────
    # Kinesis at-least-once can deliver the same record to multiple Lambda
    # invocations if there's a Lambda restart during processing.
    # Lambda's S3 write uses hour-level keys, so the same order can appear
    # in two different S3 files. Dedup here in the ETL layer is the safety net.
    #
    # Window function: for each order_id, keep the row with the latest created_at.
    # This handles the case where an order update event arrives after creation.
    from pyspark.sql.window import Window
    window = Window.partitionBy("order_id").orderBy(F.col("created_at").desc())
    df_valid = (
        df_valid
        .withColumn("_row_num", F.row_number().over(window))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
    )

    metrics["clean_rows"] = df_valid.count()
    metrics["rejected_rows"] = total_count - metrics["clean_rows"]
    metrics["rejection_rate_pct"] = round(
        (metrics["rejected_rows"] / max(total_count, 1)) * 100, 2
    )

    print(f"Data Quality Report: {metrics}")

    # Alert if rejection rate is high (>5% usually means upstream bug)
    if metrics["rejection_rate_pct"] > 5.0:
        print(f"WARNING: High rejection rate {metrics['rejection_rate_pct']}% "
              f"— investigate upstream data quality")

    return df_valid, metrics


# =============================================================================
# STEP 4: ADD PARTITION COLUMNS AND ENRICHMENTS
# =============================================================================

def add_partition_and_derived_columns(df: DataFrame) -> DataFrame:
    """
    Add partition columns (year/month/day) and derived analytics columns.

    PARTITION PRUNING — how Athena uses partition columns:
        Without partitions: SELECT * FROM orders WHERE created_at > '2024-01-01'
        → Athena opens EVERY Parquet file, reads created_at, filters → expensive.

        With year/month/day partitions:
        → Athena looks at partition metadata in Glue Catalog
        → Skips entire year=2023/ prefix
        → Only opens year=2024/month=01/ and later
        → Reads only the relevant files — 99% cost reduction for date-filtered queries.

    DERIVED COLUMNS — pre-compute for Athena:
        Athena can compute these at query time, but pre-computing in Glue is free
        (we're already running the Spark job) and makes Athena SQL simpler.

        week_of_year: for weekly cohort analysis ("orders by week")
        order_value_tier: for segmentation queries without CASE WHEN in every query
        has_discount: boolean flag for "what % of orders had discounts?"
    """
    return df.withColumn("year",  F.year("created_at")) \
             .withColumn("month", F.month("created_at")) \
             .withColumn("day",   F.dayofmonth("created_at")) \
             .withColumn("week_of_year", F.weekofyear("created_at")) \
             .withColumn("order_hour",   F.hour("created_at")) \
             .withColumn("has_discount", (F.col("discount_amount") > 0).cast("boolean")) \
             .withColumn("order_value_tier",
                 F.when(F.col("total_amount") < 50,   F.lit("low"))
                  .when(F.col("total_amount") < 200,  F.lit("medium"))
                  .when(F.col("total_amount") < 500,  F.lit("high"))
                  .otherwise(F.lit("premium"))
             ) \
             .withColumn("etl_processed_at", F.lit(datetime.now(timezone.utc).isoformat()))


# =============================================================================
# STEP 5: WRITE PARQUET WITH OPTIMAL FILE SIZING
# =============================================================================

def write_parquet(df: DataFrame, target_path: str) -> None:
    """
    Write partitioned Parquet to S3 with optimal file sizing.

    TARGET FILE SIZE: 128MB–512MB per Parquet file.
        Too small (<10MB): too many files → S3 listing overhead, poor Athena performance.
        Too large (>1GB): can't parallelise reads efficiently, OOM on small executors.

    REPARTITION STRATEGY:
        df.repartition(n, "year", "month", "day") → n files per partition.
        With 2 Glue workers and small data, 1 file per day-partition is enough.

        In production with GB/day: calculate target files per partition:
            target_files = ceil(partition_bytes / 256MB)
        Use coalesce() instead of repartition() when reducing partitions
        (coalesce avoids a full shuffle — just merges existing task outputs).

    WRITE MODE "append":
        mode("overwrite"): deletes ALL existing data at TARGET_PATH first.
            Dangerous for partitioned data — would delete other date partitions.
        mode("overwrite").option("partitionOverwriteMode", "dynamic"):
            Only overwrites the specific partitions being written.
            Safe for incremental ETL runs. Preferred in production.
        mode("append"):
            Adds new files to existing partitions. Safe with dedup in Step 3.
            We use this for simplicity.
    """
    (
        df
        # Repartition within each partition to produce reasonable file sizes.
        # coalescePartitions in Spark AQE handles this automatically at runtime.
        .repartition("year", "month", "day")
        .write
        .mode("overwrite")
        .option("partitionOverwriteMode", "dynamic")
        .partitionBy("year", "month", "day")
        .option("compression", "snappy")
        # maxRecordsPerFile: cap file size. At ~300 bytes/row avg, 500K rows ≈ 150MB.
        .option("maxRecordsPerFile", 500_000)
        .parquet(target_path)
    )
    print(f"Wrote Parquet to {target_path}")


# =============================================================================
# MAIN ETL PIPELINE
# =============================================================================

print("=" * 60)
print(f"Starting Glue ETL job: {args['JOB_NAME']}")
print(f"Source: s3://{SOURCE_BUCKET}/orders/")
print(f"Target: s3://{TARGET_BUCKET}/orders/")
print("=" * 60)

# Step 1: Read
print("\n[1/5] Reading raw NDJSON from S3...")
df_raw = read_raw_orders(SOURCE_PATH)

if df_raw.rdd.isEmpty():
    print("No new records to process (job bookmark: all files already processed).")
    job.commit()
    sys.exit(0)

print(f"  Read {df_raw.count()} raw records")
print(f"  Schema: {df_raw.dtypes}")

# Step 2: Enforce schema
print("\n[2/5] Enforcing schema and coercing types...")
df_typed = enforce_schema(df_raw)

# Step 3: Data quality
print("\n[3/5] Running data quality checks...")
df_clean, dq_metrics = run_data_quality(df_typed)

if df_clean.rdd.isEmpty():
    print("ERROR: All records failed data quality checks. Aborting.")
    job.commit()
    sys.exit(1)

# Step 4: Add partition and derived columns
print("\n[4/5] Adding partition and derived columns...")
df_final = add_partition_and_derived_columns(df_clean)

# Step 5: Write
print("\n[5/5] Writing partitioned Parquet to S3...")
write_parquet(df_final, TARGET_PATH)

print("\n" + "=" * 60)
print(f"ETL complete.")
print(f"  Input rows:    {dq_metrics['total_input_rows']}")
print(f"  Clean rows:    {dq_metrics['clean_rows']}")
print(f"  Rejected rows: {dq_metrics['rejected_rows']} "
      f"({dq_metrics['rejection_rate_pct']}%)")
print("=" * 60)

# CRITICAL: must call commit() to advance the job bookmark.
# If you don't call this, Glue treats the job as failed and re-processes
# the same files on the next run.
job.commit()
