-- =============================================================================
-- Athena Setup — Output Location and Database
-- =============================================================================
-- Run these commands in the Athena Query Editor (AWS Console → Athena)
-- BEFORE running any analytical queries.
--
-- WHAT IS ATHENA?
--   Athena is a serverless SQL engine that queries data in S3.
--   There is NO server to provision, NO database to create, NO data to load.
--   You point Athena at S3 paths registered in the Glue Catalog, and run SQL.
--
--   Under the hood: Athena is Presto (now Trino) — a distributed SQL engine
--   originally built at Facebook. AWS manages the cluster; you pay per query.
--
-- PRICING MODEL: $5.00 per TB of data scanned.
--   Compressed Parquet reduces this dramatically:
--     Raw NDJSON:          1 GB stored → Athena scans ~1 GB → $0.005/query
--     Snappy Parquet:      1 GB raw → ~200 MB Parquet → Athena scans 200 MB → $0.001/query
--     With partitioning:   date-filtered query → scans only matching day → often <$0.0001
--   For our demo dataset: queries cost fractions of a cent.
--
-- HOW ATHENA KNOWS WHERE DATA IS:
--   Athena reads table definitions from the Glue Data Catalog.
--   The Catalog stores: table name, S3 location, file format, column names + types.
--   Glue Crawlers populated this catalog by scanning our S3 Parquet files.
--
-- ALTERNATIVE: CREATE TABLE manually in Athena (shown below for learning).
--   In production: use Glue Crawlers or Terraform to manage catalog entries.
-- =============================================================================

-- Step 1: Set query result location.
-- Athena writes query results as CSV to S3. You MUST configure this before
-- running queries. Do it in Athena Console → Settings → Query result location.
-- Example: s3://ecommerce-processed-{account}-us-east-1/athena-results/
-- (There's no SQL for this — it's a console setting.)

-- Step 2: Create Athena workgroup (optional but recommended for cost control)
-- Workgroups let you:
--   - Set per-query data scan limits (e.g., fail queries scanning >10GB)
--   - Separate query results by team/project
--   - Track cost per workgroup
-- This is done via AWS Console or CDK (not shown here to keep focus on SQL).

-- Step 3: Use the Glue database
-- This tells Athena to look for tables in the ecommerce_db Glue Catalog database.
-- Equivalent to "USE database" in standard SQL.

-- In Athena Query Editor, set the database dropdown to: ecommerce_db
-- OR prefix every table reference with: ecommerce_db.orders

-- =============================================================================
-- MANUALLY CREATE TABLES (for learning — Glue Crawler does this automatically)
-- =============================================================================
-- Understanding the DDL helps you know WHAT the crawler generates.
-- In production you'd rely on the crawler. Here we show both so you understand.

-- ORDERS table pointing at processed Parquet
-- LOCATION must match exactly where Glue ETL job writes Parquet files.
-- TBLPROPERTIES 'has_encrypted_data'='false': Athena needs this hint for SSE-S3.

CREATE EXTERNAL TABLE IF NOT EXISTS ecommerce_db.orders_parquet (
    order_id          STRING,
    customer_id       INT,
    product_id        INT,
    product_name      STRING,
    category          STRING,
    quantity          INT,
    unit_price        DECIMAL(12,2),
    discount_pct      DOUBLE,
    discount_amount   DECIMAL(12,2),
    tax_amount        DECIMAL(12,2),
    total_amount      DECIMAL(12,2),
    status            STRING,
    created_at        TIMESTAMP,
    updated_at        TIMESTAMP,
    shipping_country  STRING,
    shipping_city     STRING,
    schema_version    STRING,
    week_of_year      INT,
    order_hour        INT,
    has_discount      BOOLEAN,
    order_value_tier  STRING,
    etl_processed_at  STRING
)
PARTITIONED BY (
    year   INT,
    month  INT,
    day    INT
)
STORED AS PARQUET
LOCATION 's3://ecommerce-processed-ACCOUNT_ID-us-east-1/orders/'
TBLPROPERTIES (
    'parquet.compression'='SNAPPY',
    'has_encrypted_data'='false',
    -- classification: tells Glue Crawlers this is Parquet
    'classification'='parquet'
);

-- After creating the table, register partitions.
-- Without this, Athena doesn't know which year/month/day subdirectories exist.
-- MSCK REPAIR TABLE scans S3 and registers all found partitions.
-- Run this after every ETL job that creates new partitions.
-- (In production: use ALTER TABLE ADD PARTITION explicitly, or Glue Crawler.)
MSCK REPAIR TABLE ecommerce_db.orders_parquet;

-- CUSTOMERS dimension table (full refresh, no partitioning needed for ~1000 rows)
CREATE EXTERNAL TABLE IF NOT EXISTS ecommerce_db.customers (
    customer_id         INT,
    email               STRING,
    full_name           STRING,
    country             STRING,
    city                STRING,
    segment             STRING,
    registration_date   STRING,
    is_active           BOOLEAN,
    created_at          TIMESTAMP,
    updated_at          TIMESTAMP,
    etl_synced_at       TIMESTAMP
)
STORED AS PARQUET
LOCATION 's3://ecommerce-processed-ACCOUNT_ID-us-east-1/dimensions/customers/'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- PRODUCTS dimension table
CREATE EXTERNAL TABLE IF NOT EXISTS ecommerce_db.products (
    product_id    INT,
    name          STRING,
    category      STRING,
    base_price    DECIMAL(10,2),
    is_active     BOOLEAN,
    created_at    TIMESTAMP,
    etl_synced_at TIMESTAMP
)
STORED AS PARQUET
LOCATION 's3://ecommerce-processed-ACCOUNT_ID-us-east-1/dimensions/products/'
TBLPROPERTIES ('parquet.compression'='SNAPPY');
