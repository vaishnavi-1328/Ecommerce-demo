-- =============================================================================
-- RDS PostgreSQL Analytics — Operational SQL Queries
-- =============================================================================
-- These queries run against the RDS PostgreSQL instance (not Athena).
-- Use for: operational reports, debugging, data quality checks, ad-hoc analysis
-- where you need EXACT results (not approx_percentile), latest data, or JOINs
-- with dimension data that hasn't been synced to S3 yet.
--
-- HOW TO RUN:
--   Option 1: psql CLI via SSM tunnel (see scripts/bootstrap_rds.py)
--   Option 2: DBeaver / TablePlus / DataGrip pointed at the tunnel endpoint
--   Option 3: AWS RDS Query Editor (only for Aurora, not standard RDS)
--   Option 4: Lambda function with psycopg2 (already set up in stream_processor)
--
-- WHEN TO USE RDS vs ATHENA:
--   RDS:   operational queries, <1s latency needed, joins with live dimension data,
--          exact counts, INSERT/UPDATE/DELETE, ACID transactions
--   Athena: analytical queries on historical data, large scans, aggregations,
--           cheaper per TB, no connection management, schema-on-read
-- =============================================================================

-- =============================================================================
-- SECTION A: OPERATIONAL HEALTH CHECKS
-- =============================================================================

-- A1. Check data is flowing — orders in the last hour
-- Run this immediately after invoking the data generator to verify end-to-end flow:
--   API Gateway → Lambda → Kinesis → Lambda → RDS
SELECT
    COUNT(*)                                AS orders_last_hour,
    ROUND(SUM(total_amount)::NUMERIC, 2)    AS revenue_last_hour,
    MAX(created_at)                         AS most_recent_order,
    NOW() - MAX(created_at)                 AS time_since_last_order
FROM orders
WHERE created_at >= NOW() - INTERVAL '1 hour';


-- A2. Orders per minute — is the pipeline keeping up with the generator?
-- If this shows gaps, Kinesis consumer may be falling behind.
SELECT
    DATE_TRUNC('minute', created_at)    AS minute,
    COUNT(*)                            AS orders_per_minute
FROM orders
WHERE created_at >= NOW() - INTERVAL '30 minutes'
GROUP BY 1
ORDER BY 1 DESC;


-- A3. Check for missing data — gaps in the sequence suggest Kinesis records were lost
-- (This only works if orders are created sequentially; with UUIDs, look for time gaps instead)
SELECT
    DATE_TRUNC('hour', created_at)  AS hour,
    COUNT(*)                        AS order_count
FROM orders
WHERE created_at >= NOW() - INTERVAL '24 hours'
GROUP BY 1
ORDER BY 1;


-- A4. Connection stats — how many connections is Lambda using?
-- Useful for tuning reserved_concurrent_executions in compute_stack.py.
-- Run during an active pipeline load test.
SELECT
    application_name,
    COUNT(*)    AS connection_count,
    state
FROM pg_stat_activity
WHERE datname = 'ecommerce'
GROUP BY application_name, state
ORDER BY connection_count DESC;
-- Expect to see 'stream_processor_lambda' in application_name (set in db_connection.py)


-- A5. Slow query detection using pg_stat_statements
-- pg_stat_statements is enabled in 01_schema.sql.
-- Shows queries sorted by total execution time — find your most expensive queries.
SELECT
    ROUND((total_exec_time / 1000)::NUMERIC, 2) AS total_seconds,
    calls,
    ROUND((mean_exec_time)::NUMERIC, 2)         AS avg_ms,
    ROUND((stddev_exec_time)::NUMERIC, 2)        AS stddev_ms,
    -- query text truncated to 100 chars for readability
    LEFT(query, 100)                             AS query_snippet
FROM pg_stat_statements
ORDER BY total_exec_time DESC
LIMIT 20;


-- =============================================================================
-- SECTION B: REVENUE REPORTS (OPERATIONAL)
-- =============================================================================

-- B1. Live daily revenue — TODAY's numbers (not yesterday's Athena refresh)
-- Use RDS for today's data; Athena for historical trends.
SELECT
    DATE(created_at AT TIME ZONE 'UTC')  AS order_date,
    status,
    COUNT(*)                             AS order_count,
    ROUND(SUM(total_amount), 2)          AS revenue
FROM orders
WHERE created_at >= CURRENT_DATE
GROUP BY 1, 2
ORDER BY 1 DESC, 2;


-- B2. Use the pre-built view (defined in 01_schema.sql)
-- Views hide complexity — this reads identically to a table from the caller's perspective.
SELECT * FROM daily_revenue ORDER BY order_date DESC LIMIT 30;

-- See how the view was defined:
\d+ daily_revenue


-- B3. Revenue by customer segment via JOIN
-- This is fast in RDS because both tables are co-located and indexed.
-- (Same query as Athena C1, but against live operational data.)
SELECT
    c.segment,
    COUNT(DISTINCT o.customer_id)   AS unique_customers,
    COUNT(o.order_id)               AS total_orders,
    ROUND(SUM(o.total_amount), 2)   AS total_revenue,
    ROUND(AVG(o.total_amount), 2)   AS avg_order_value
FROM orders o
JOIN customers c ON o.customer_id = c.customer_id
WHERE o.status NOT IN ('cancelled', 'refunded')
GROUP BY c.segment
ORDER BY total_revenue DESC;


-- =============================================================================
-- SECTION C: DATA QUALITY QUERIES (OPERATIONAL)
-- =============================================================================

-- C1. Find duplicate order_ids (should be zero — idempotency check)
-- If this returns rows, the ON CONFLICT logic in stream_processor.py has a bug.
SELECT order_id, COUNT(*) AS count
FROM orders
GROUP BY order_id
HAVING COUNT(*) > 1
ORDER BY count DESC
LIMIT 10;


-- C2. Null analysis — how complete is the data?
-- Measures completeness (one of the six DQ dimensions).
SELECT
    COUNT(*)                                                AS total_rows,
    COUNT(*) FILTER (WHERE customer_id IS NULL)             AS null_customer_id,
    COUNT(*) FILTER (WHERE product_id IS NULL)              AS null_product_id,
    COUNT(*) FILTER (WHERE total_amount IS NULL)            AS null_total_amount,
    COUNT(*) FILTER (WHERE total_amount <= 0)               AS non_positive_amount,
    COUNT(*) FILTER (WHERE status IS NULL)                  AS null_status,
    COUNT(*) FILTER (WHERE created_at IS NULL)              AS null_created_at,
    COUNT(*) FILTER (WHERE created_at > NOW() + INTERVAL '5 minutes') AS future_orders
FROM orders;


-- C3. Financial consistency check — does total ≈ (price × qty) - discount + tax?
-- Flags orders where the math is off by more than $0.05.
-- In production, this would trigger a data quality alert.
SELECT
    order_id,
    quantity,
    unit_price,
    discount_amount,
    tax_amount,
    total_amount,
    ROUND(unit_price * quantity - discount_amount + tax_amount, 2) AS expected_total,
    ROUND(total_amount - (unit_price * quantity - discount_amount + tax_amount), 2) AS discrepancy
FROM orders
WHERE ABS(
    total_amount - (unit_price * quantity - discount_amount + tax_amount)
) > 0.05
LIMIT 20;


-- =============================================================================
-- SECTION D: ADVANCED POSTGRESQL ANALYTICS
-- =============================================================================

-- D1. Customer percentile ranking with NTILE
-- NTILE(4) divides customers into 4 equal groups by LTV.
-- Group 4 = top 25% highest-value customers = "VIP segment"
WITH customer_ltv AS (
    SELECT
        customer_id,
        ROUND(SUM(total_amount), 2) AS ltv
    FROM orders
    WHERE status NOT IN ('cancelled', 'refunded')
    GROUP BY customer_id
)
SELECT
    customer_id,
    ltv,
    NTILE(4) OVER (ORDER BY ltv)    AS quartile,
    -- quartile 4 = top 25%, quartile 1 = bottom 25%
    PERCENT_RANK() OVER (ORDER BY ltv) AS percent_rank,
    CUME_DIST()    OVER (ORDER BY ltv) AS cumulative_distribution
FROM customer_ltv
ORDER BY ltv DESC;


-- D2. Order event sourcing — audit trail for one order
-- Shows every state transition for a specific order.
-- In production: used for customer service ("why is my order late?")
SELECT
    e.event_id,
    e.event_type,
    e.status,
    e.recorded_at,
    e.recorded_at - LAG(e.recorded_at) OVER (
        PARTITION BY e.order_id ORDER BY e.recorded_at
    ) AS time_in_previous_state
FROM order_events e
WHERE e.order_id = '00000000-0000-0000-0000-000000000001'  -- replace with real order_id
ORDER BY e.recorded_at;


-- D3. Median processing time from confirmed to shipped
-- Using PERCENTILE_CONT — exact median (vs Athena's approx_percentile).
-- This is why you sometimes need RDS for precise statistical queries.
WITH status_transitions AS (
    SELECT
        order_id,
        MIN(recorded_at) FILTER (WHERE status = 'confirmed') AS confirmed_at,
        MIN(recorded_at) FILTER (WHERE status = 'shipped')   AS shipped_at
    FROM order_events
    GROUP BY order_id
)
SELECT
    COUNT(*) FILTER (WHERE shipped_at IS NOT NULL)      AS orders_with_shipment,
    ROUND(
        PERCENTILE_CONT(0.50) WITHIN GROUP (
            ORDER BY EXTRACT(EPOCH FROM (shipped_at - confirmed_at)) / 3600
        )::NUMERIC,
        1
    )                                                   AS median_hours_to_ship,
    ROUND(
        PERCENTILE_CONT(0.95) WITHIN GROUP (
            ORDER BY EXTRACT(EPOCH FROM (shipped_at - confirmed_at)) / 3600
        )::NUMERIC,
        1
    )                                                   AS p95_hours_to_ship
FROM status_transitions
WHERE confirmed_at IS NOT NULL AND shipped_at IS NOT NULL;


-- D4. Index usage — verify your indexes are being used
-- If seq_scan >> idx_scan for a table, add an index on the filtered column.
-- High seq_scan on orders table = missing index on the WHERE clause column.
SELECT
    schemaname,
    tablename,
    indexname,
    idx_scan    AS times_index_used,
    idx_tup_read,
    idx_tup_fetch
FROM pg_stat_user_indexes
WHERE tablename IN ('orders', 'customers', 'products', 'order_events')
ORDER BY tablename, idx_scan DESC;


-- D5. Table bloat and storage — how big is each table?
SELECT
    tablename,
    pg_size_pretty(pg_total_relation_size(quote_ident(tablename))) AS total_size,
    pg_size_pretty(pg_relation_size(quote_ident(tablename)))        AS table_size,
    pg_size_pretty(
        pg_total_relation_size(quote_ident(tablename))
        - pg_relation_size(quote_ident(tablename))
    )                                                               AS index_size,
    n_live_tup                                                      AS live_rows,
    n_dead_tup                                                      AS dead_rows
FROM pg_tables
JOIN pg_stat_user_tables USING (tablename)
WHERE schemaname = 'public'
ORDER BY pg_total_relation_size(quote_ident(tablename)) DESC;
-- n_dead_tup: rows that have been deleted/updated but not yet VACUUM'd.
-- High dead_tup → run VACUUM ANALYZE <table>; to reclaim space.
-- RDS runs autovacuum automatically, but it's good to know the concept.
