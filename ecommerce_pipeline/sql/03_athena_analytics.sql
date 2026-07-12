-- =============================================================================
-- Athena Analytics SQL Library
-- E-Commerce Pipeline — Full Query Reference
-- =============================================================================
-- USAGE: Run each query in the Athena Console (Query Editor tab).
--        Each query includes: cost estimate, explanation, and variation ideas.
--
-- READING QUERY COST:
--   After a query runs, Athena shows "Data scanned: X MB" in the results pane.
--   Cost = (MB scanned / 1,000,000) × $5.00
--   For this demo dataset: most queries scan <1MB → cost = fractions of a cent.
--
-- HOW PARTITION PRUNING WORKS IN PRACTICE:
--   The WHERE clause tells Athena which partitions to open.
--   year=2024, month=1, day=15 → opens only that folder's Parquet files.
--   No WHERE on date → opens ALL partitions (full table scan).
--   Always filter on partition columns for production analytical queries.
-- =============================================================================

-- =============================================================================
-- SECTION A: BASIC EXPLORATION
-- =============================================================================

-- A1. Count orders and check data arrived
-- Data scanned: ~1MB (Parquet column statistics allow count without reading all data)
SELECT COUNT(*) AS total_orders
FROM ecommerce_db.orders_parquet;

-- A2. Most recent order (verify streaming is working)
SELECT order_id, customer_id, total_amount, status, created_at
FROM ecommerce_db.orders_parquet
ORDER BY created_at DESC
LIMIT 10;

-- A3. Schema inspection (Athena equivalent of DESCRIBE TABLE)
-- Returns column names and types — useful to verify Glue crawler ran correctly
DESCRIBE ecommerce_db.orders_parquet;

-- A4. Check partition coverage — which dates have data?
-- This reads partition metadata only (no data scan cost)
SELECT year, month, day, COUNT(*) AS orders_in_partition
FROM ecommerce_db.orders_parquet
GROUP BY year, month, day
ORDER BY year, month, day;


-- =============================================================================
-- SECTION B: REVENUE ANALYTICS
-- =============================================================================

-- B1. Daily revenue summary — the most common executive report
-- Partition pruning: add WHERE year=2024 AND month=1 to reduce scan cost.
-- COALESCE handles any unexpected null total_amounts gracefully.
SELECT
    DATE(created_at)                AS order_date,
    COUNT(*)                        AS order_count,
    COUNT(DISTINCT customer_id)     AS unique_customers,
    ROUND(SUM(total_amount), 2)     AS total_revenue,
    ROUND(AVG(total_amount), 2)     AS avg_order_value,
    ROUND(MIN(total_amount), 2)     AS min_order,
    ROUND(MAX(total_amount), 2)     AS max_order,
    ROUND(STDDEV(total_amount), 2)  AS stddev_order_value,
    -- Median: use approx_percentile for efficiency (exact median requires full sort)
    -- approx_percentile uses the t-digest algorithm — ~1% error, much cheaper.
    ROUND(approx_percentile(CAST(total_amount AS DOUBLE), 0.50), 2) AS median_order_value,
    ROUND(approx_percentile(CAST(total_amount AS DOUBLE), 0.95), 2) AS p95_order_value
FROM ecommerce_db.orders_parquet
WHERE status NOT IN ('cancelled', 'refunded')
GROUP BY DATE(created_at)
ORDER BY order_date DESC;


-- B2. Revenue by hour-of-day (spot peak ordering times)
-- When does revenue peak? Use for staffing / infrastructure scaling decisions.
SELECT
    order_hour,
    COUNT(*)                    AS order_count,
    ROUND(SUM(total_amount), 2) AS hourly_revenue,
    ROUND(AVG(total_amount), 2) AS avg_order_value
FROM ecommerce_db.orders_parquet
WHERE status NOT IN ('cancelled', 'refunded')
GROUP BY order_hour
ORDER BY order_hour;


-- B3. Revenue by category with percentage contribution
-- WINDOW FUNCTION SUM() OVER (): computes total revenue across all categories
-- without a subquery. "What fraction of revenue does electronics contribute?"
SELECT
    category,
    COUNT(*)                           AS order_count,
    ROUND(SUM(total_amount), 2)        AS category_revenue,
    ROUND(AVG(total_amount), 2)        AS avg_order_value,
    -- SUM() OVER () = grand total across all rows in result set
    ROUND(
        SUM(total_amount) * 100.0
        / SUM(SUM(total_amount)) OVER (),
        1
    )                                  AS revenue_share_pct,
    RANK() OVER (ORDER BY SUM(total_amount) DESC) AS revenue_rank
FROM ecommerce_db.orders_parquet
WHERE status NOT IN ('cancelled', 'refunded')
GROUP BY category
ORDER BY category_revenue DESC;


-- B4. Week-over-week revenue growth
-- CTE (Common Table Expression) = named subquery.
-- Use CTEs to break complex queries into readable steps.
-- Athena supports CTEs (WITH clauses) in all query types.
WITH weekly_revenue AS (
    SELECT
        year,
        week_of_year,
        ROUND(SUM(total_amount), 2)  AS revenue,
        COUNT(*)                     AS order_count
    FROM ecommerce_db.orders_parquet
    WHERE status NOT IN ('cancelled', 'refunded')
    GROUP BY year, week_of_year
),
revenue_with_lag AS (
    SELECT
        year,
        week_of_year,
        revenue,
        order_count,
        -- LAG(): access the previous row's value in the same window.
        -- Here: previous week's revenue for the same year.
        LAG(revenue, 1) OVER (
            PARTITION BY year ORDER BY week_of_year
        ) AS prev_week_revenue
    FROM weekly_revenue
)
SELECT
    year,
    week_of_year,
    revenue,
    order_count,
    prev_week_revenue,
    ROUND(
        (revenue - prev_week_revenue) / NULLIF(prev_week_revenue, 0) * 100,
        1
    ) AS wow_growth_pct
    -- NULLIF(x, 0): returns null if x=0, preventing division-by-zero error.
    -- Standard SQL pattern for safe division.
FROM revenue_with_lag
ORDER BY year, week_of_year;


-- =============================================================================
-- SECTION C: CUSTOMER ANALYTICS (JOINS WITH DIMENSION TABLES)
-- =============================================================================

-- C1. Revenue by customer segment (JOIN with customers dimension)
-- This demonstrates the benefit of syncing RDS dimensions to S3:
-- orders (S3 Parquet) JOIN customers (S3 Parquet) — both in Athena.
-- No federated query needed, no RDS load.
SELECT
    c.segment,
    COUNT(DISTINCT o.customer_id)   AS unique_customers,
    COUNT(o.order_id)               AS total_orders,
    ROUND(SUM(o.total_amount), 2)   AS total_revenue,
    ROUND(AVG(o.total_amount), 2)   AS avg_order_value,
    ROUND(
        COUNT(o.order_id) * 1.0 / COUNT(DISTINCT o.customer_id),
        1
    )                               AS orders_per_customer
FROM ecommerce_db.orders_parquet o
JOIN ecommerce_db.customers c ON o.customer_id = c.customer_id
WHERE o.status NOT IN ('cancelled', 'refunded')
GROUP BY c.segment
ORDER BY total_revenue DESC;


-- C2. Top 20 customers by lifetime value
-- LTV = total revenue from a customer across their order history.
-- Business use: identify VIPs for retention campaigns.
SELECT
    o.customer_id,
    c.full_name,
    c.segment,
    c.country,
    COUNT(o.order_id)               AS total_orders,
    ROUND(SUM(o.total_amount), 2)   AS lifetime_value,
    ROUND(AVG(o.total_amount), 2)   AS avg_order_value,
    MIN(DATE(o.created_at))         AS first_order_date,
    MAX(DATE(o.created_at))         AS last_order_date,
    -- DATEDIFF not available in Athena (Presto dialect); use date_diff()
    date_diff('day', MIN(o.created_at), MAX(o.created_at)) AS days_active
FROM ecommerce_db.orders_parquet o
JOIN ecommerce_db.customers c ON o.customer_id = c.customer_id
WHERE o.status NOT IN ('cancelled', 'refunded')
GROUP BY o.customer_id, c.full_name, c.segment, c.country
ORDER BY lifetime_value DESC
LIMIT 20;


-- C3. Geographic revenue breakdown — WHERE do orders come from?
SELECT
    shipping_country,
    COUNT(*)                        AS order_count,
    COUNT(DISTINCT customer_id)     AS unique_customers,
    ROUND(SUM(total_amount), 2)     AS total_revenue,
    ROUND(AVG(total_amount), 2)     AS avg_order_value
FROM ecommerce_db.orders_parquet
WHERE status NOT IN ('cancelled', 'refunded')
  AND shipping_country IS NOT NULL
GROUP BY shipping_country
ORDER BY total_revenue DESC
LIMIT 30;


-- C4. Customer retention cohort analysis
-- Cohort: group customers by their first order month.
-- For each cohort, see how many were still ordering in months 1, 2, 3...
-- This is the "retention curve" — a key product health metric.
WITH first_orders AS (
    -- Find each customer's first order month
    SELECT
        customer_id,
        DATE_TRUNC('month', MIN(created_at)) AS cohort_month
    FROM ecommerce_db.orders_parquet
    GROUP BY customer_id
),
customer_orders AS (
    -- For each order, calculate how many months after cohort month it occurred
    SELECT
        o.customer_id,
        f.cohort_month,
        DATE_TRUNC('month', o.created_at) AS order_month,
        -- date_diff in Presto (Athena): integer months between two timestamps
        date_diff('month', f.cohort_month, DATE_TRUNC('month', o.created_at)) AS months_since_first
    FROM ecommerce_db.orders_parquet o
    JOIN first_orders f ON o.customer_id = f.customer_id
)
SELECT
    cohort_month,
    months_since_first,
    COUNT(DISTINCT customer_id)    AS active_customers,
    -- Retention rate: customers active in month N / customers in cohort
    ROUND(
        COUNT(DISTINCT customer_id) * 100.0
        / FIRST_VALUE(COUNT(DISTINCT customer_id))
              OVER (PARTITION BY cohort_month ORDER BY months_since_first),
        1
    ) AS retention_pct
    -- FIRST_VALUE(): gets the count from months_since_first=0 (cohort size)
    -- Used to normalise retention rate against original cohort.
FROM customer_orders
GROUP BY cohort_month, months_since_first
ORDER BY cohort_month, months_since_first;


-- =============================================================================
-- SECTION D: ORDER STATUS AND OPERATIONAL ANALYTICS
-- =============================================================================

-- D1. Order funnel — conversion through status stages
-- What % of orders make it from pending → delivered?
-- "Funnel analysis" is a core e-commerce metric.
SELECT
    status,
    COUNT(*)                                             AS order_count,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 1)  AS pct_of_all_orders,
    ROUND(SUM(total_amount), 2)                          AS status_revenue
FROM ecommerce_db.orders_parquet
GROUP BY status
ORDER BY
    -- Sort by logical funnel order, not alphabetical
    CASE status
        WHEN 'pending'    THEN 1
        WHEN 'confirmed'  THEN 2
        WHEN 'processing' THEN 3
        WHEN 'shipped'    THEN 4
        WHEN 'delivered'  THEN 5
        WHEN 'cancelled'  THEN 6
        WHEN 'refunded'   THEN 7
        ELSE 8
    END;


-- D2. Discount analysis — are discounts driving revenue or cannibalising it?
SELECT
    has_discount,
    COUNT(*)                                             AS order_count,
    ROUND(AVG(total_amount), 2)                          AS avg_order_value,
    ROUND(SUM(total_amount), 2)                          AS total_revenue,
    ROUND(AVG(CAST(discount_pct AS DOUBLE)) * 100, 1)   AS avg_discount_pct,
    ROUND(SUM(discount_amount), 2)                       AS total_discounts_given
FROM ecommerce_db.orders_parquet
WHERE status NOT IN ('cancelled', 'refunded')
GROUP BY has_discount;


-- D3. Order value tier distribution
-- Is revenue driven by many small orders or few large ones?
SELECT
    order_value_tier,
    COUNT(*)                        AS order_count,
    ROUND(SUM(total_amount), 2)     AS tier_revenue,
    ROUND(AVG(total_amount), 2)     AS avg_in_tier,
    ROUND(
        SUM(total_amount) * 100.0 / SUM(SUM(total_amount)) OVER (),
        1
    )                               AS revenue_share_pct
FROM ecommerce_db.orders_parquet
WHERE status NOT IN ('cancelled', 'refunded')
GROUP BY order_value_tier
ORDER BY
    CASE order_value_tier
        WHEN 'low'     THEN 1
        WHEN 'medium'  THEN 2
        WHEN 'high'    THEN 3
        WHEN 'premium' THEN 4
    END;


-- =============================================================================
-- SECTION E: PRODUCT ANALYTICS
-- =============================================================================

-- E1. Top products by revenue with category context
SELECT
    o.product_id,
    p.name                          AS product_name,
    o.category,
    COUNT(o.order_id)               AS units_ordered,
    SUM(o.quantity)                 AS total_quantity_sold,
    ROUND(SUM(o.total_amount), 2)   AS total_revenue,
    ROUND(AVG(o.total_amount), 2)   AS avg_order_revenue,
    -- Compare to product's base price
    ROUND(AVG(CAST(o.unit_price AS DOUBLE)), 2)  AS avg_selling_price,
    ROUND(AVG(CAST(p.base_price AS DOUBLE)), 2)  AS list_base_price
FROM ecommerce_db.orders_parquet o
JOIN ecommerce_db.products p ON o.product_id = p.product_id
WHERE o.status NOT IN ('cancelled', 'refunded')
GROUP BY o.product_id, p.name, o.category
ORDER BY total_revenue DESC;


-- E2. Category cross-sell matrix
-- Do customers who buy electronics also buy fitness products?
-- Self-join orders on customer_id to find co-purchased categories.
-- (Simplified version — real market basket analysis uses association rules.)
SELECT
    a.category AS category_a,
    b.category AS category_b,
    COUNT(DISTINCT a.customer_id) AS customers_bought_both
FROM ecommerce_db.orders_parquet a
JOIN ecommerce_db.orders_parquet b
    ON a.customer_id = b.customer_id
    AND a.category < b.category  -- avoid duplicate pairs (A,B) and (B,A)
WHERE a.status NOT IN ('cancelled', 'refunded')
  AND b.status NOT IN ('cancelled', 'refunded')
GROUP BY a.category, b.category
ORDER BY customers_bought_both DESC;


-- =============================================================================
-- SECTION F: ADVANCED WINDOW FUNCTIONS
-- =============================================================================
-- Window functions are a key SQL interview topic. Master these.

-- F1. Running total revenue by day (cumulative sum)
-- SUM() OVER (ORDER BY ...) = cumulative / running sum.
-- Shows total revenue accumulated since the beginning of recorded time.
SELECT
    DATE(created_at)                AS order_date,
    ROUND(SUM(total_amount), 2)     AS daily_revenue,
    ROUND(
        SUM(SUM(total_amount)) OVER (
            ORDER BY DATE(created_at)
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ),
        2
    )                               AS cumulative_revenue
    -- ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW:
    -- Include all rows from start of window up to and including current row.
    -- This is the standard running total frame. Memorise this clause.
FROM ecommerce_db.orders_parquet
WHERE status NOT IN ('cancelled', 'refunded')
GROUP BY DATE(created_at)
ORDER BY order_date;


-- F2. 7-day moving average of daily revenue (smooths noise)
-- Moving average removes day-to-day volatility to show the trend.
-- Business use: "is our revenue trending up or down this month?"
WITH daily AS (
    SELECT
        DATE(created_at)                AS order_date,
        ROUND(SUM(total_amount), 2)     AS daily_revenue
    FROM ecommerce_db.orders_parquet
    WHERE status NOT IN ('cancelled', 'refunded')
    GROUP BY DATE(created_at)
)
SELECT
    order_date,
    daily_revenue,
    ROUND(
        AVG(CAST(daily_revenue AS DOUBLE)) OVER (
            ORDER BY order_date
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
            -- "6 preceding": include this row + 6 rows before = 7-day window
        ),
        2
    ) AS moving_avg_7d
FROM daily
ORDER BY order_date;


-- F3. Customer ranking within each segment (RANK vs DENSE_RANK vs ROW_NUMBER)
-- A classic interview question: what is the difference between these three?
--
-- ROW_NUMBER(): sequential integers, no ties (1, 2, 3, 4, 5)
-- RANK():       ties get same rank, next rank skips (1, 2, 2, 4, 5) ← gaps
-- DENSE_RANK(): ties get same rank, next rank does NOT skip (1, 2, 2, 3, 4)
--
-- Use ROW_NUMBER when: you need exactly N results per group (top-3 per segment)
-- Use RANK when: you want standard competition ranking with gaps
-- Use DENSE_RANK when: you want continuous ranking without gaps
WITH customer_segment_revenue AS (
    SELECT
        c.segment,
        o.customer_id,
        c.full_name,
        ROUND(SUM(o.total_amount), 2) AS ltv
    FROM ecommerce_db.orders_parquet o
    JOIN ecommerce_db.customers c ON o.customer_id = c.customer_id
    WHERE o.status NOT IN ('cancelled', 'refunded')
    GROUP BY c.segment, o.customer_id, c.full_name
)
SELECT
    segment,
    customer_id,
    full_name,
    ltv,
    ROW_NUMBER()  OVER (PARTITION BY segment ORDER BY ltv DESC) AS rn,
    RANK()        OVER (PARTITION BY segment ORDER BY ltv DESC) AS rnk,
    DENSE_RANK()  OVER (PARTITION BY segment ORDER BY ltv DESC) AS dense_rnk
FROM customer_segment_revenue
QUALIFY ROW_NUMBER() OVER (PARTITION BY segment ORDER BY ltv DESC) <= 5
-- QUALIFY: Trino/Athena extension — filter on window function results
-- without needing a subquery. Equivalent to:
--   SELECT * FROM (...) WHERE rn <= 5
ORDER BY segment, rn;


-- F4. Percentile distribution of order values
-- What does the distribution of order values look like?
-- Are there outliers? Is it normal/skewed?
SELECT
    ROUND(approx_percentile(CAST(total_amount AS DOUBLE), 0.10), 2) AS p10,
    ROUND(approx_percentile(CAST(total_amount AS DOUBLE), 0.25), 2) AS p25,
    ROUND(approx_percentile(CAST(total_amount AS DOUBLE), 0.50), 2) AS p50_median,
    ROUND(approx_percentile(CAST(total_amount AS DOUBLE), 0.75), 2) AS p75,
    ROUND(approx_percentile(CAST(total_amount AS DOUBLE), 0.90), 2) AS p90,
    ROUND(approx_percentile(CAST(total_amount AS DOUBLE), 0.95), 2) AS p95,
    ROUND(approx_percentile(CAST(total_amount AS DOUBLE), 0.99), 2) AS p99,
    ROUND(AVG(CAST(total_amount AS DOUBLE)), 2)                     AS mean,
    -- If mean >> median: right-skewed distribution (a few large orders pull up mean)
    -- If mean ≈ median: roughly symmetric distribution
    ROUND(AVG(CAST(total_amount AS DOUBLE)) - approx_percentile(CAST(total_amount AS DOUBLE), 0.50), 2) AS mean_minus_median
FROM ecommerce_db.orders_parquet
WHERE status NOT IN ('cancelled', 'refunded');


-- =============================================================================
-- SECTION G: CTAS (CREATE TABLE AS SELECT) — MATERIALISE EXPENSIVE QUERIES
-- =============================================================================
-- CTAS creates a new S3-backed table from a SELECT result.
-- Use this to materialise expensive aggregations so dashboards don't re-run
-- the full query every time.
--
-- Cost: CTAS itself costs based on data scanned (same as SELECT).
--       The resulting table is stored in S3 (cheap).
--       Future queries against the CTAS table are fast + cheap (small data).
--
-- Pattern: run CTAS daily (or on a schedule) → dashboard queries the CTAS table.
-- This is essentially "serverless materialised views" on Athena.

CREATE TABLE ecommerce_db.daily_revenue_summary
WITH (
    format           = 'PARQUET',
    parquet_compression = 'SNAPPY',
    -- external_location: where to write the resulting Parquet files.
    -- Use a dedicated prefix so it's easy to identify and clean up.
    external_location = 's3://ecommerce-processed-ACCOUNT_ID-us-east-1/aggregated/daily_revenue/',
    -- Partition the CTAS output too (optional, useful for large result sets)
    partitioned_by   = ARRAY['year']
)
AS
SELECT
    DATE(created_at)                AS order_date,
    YEAR(created_at)                AS year,
    COUNT(*)                        AS order_count,
    COUNT(DISTINCT customer_id)     AS unique_customers,
    ROUND(SUM(total_amount), 2)     AS total_revenue,
    ROUND(AVG(total_amount), 2)     AS avg_order_value
FROM ecommerce_db.orders_parquet
WHERE status NOT IN ('cancelled', 'refunded')
GROUP BY DATE(created_at), YEAR(created_at);

-- Note: to re-run CTAS, you must DROP the table first:
--   DROP TABLE ecommerce_db.daily_revenue_summary;
-- Then run the CTAS again. This also deletes the S3 data at external_location.
