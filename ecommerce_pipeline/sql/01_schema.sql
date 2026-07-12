-- =============================================================================
-- E-Commerce Pipeline — RDS PostgreSQL Schema
-- =============================================================================
-- Run this once after RDS is deployed to create all tables.
-- How to run: see scripts/bootstrap_rds.py
--
-- SCHEMA DESIGN PHILOSOPHY:
--   This is an OPERATIONAL schema — optimised for writes from Lambda and
--   point-lookups (find order X, find customer Y). It is NOT optimised for
--   analytical queries (aggregations over millions of rows).
--
--   For analytics: use Athena on S3 Parquet (cheap, no load on RDS).
--   For operational queries: use this RDS schema with proper indexes.
--   This separation is the "CQRS" pattern (Command Query Responsibility Segregation):
--     Commands (writes) → RDS
--     Queries (analytics) → Athena / Redshift
--
-- POSTGRESQL-SPECIFIC FEATURES USED:
--   - UUID type: stored natively as 16 bytes (not 36-char string)
--   - NUMERIC(12,2): exact decimal arithmetic (never use FLOAT for money)
--   - TIMESTAMPTZ: stores timezone-aware timestamps (always use over TIMESTAMP)
--   - ON CONFLICT (upsert): PostgreSQL-specific INSERT ... ON CONFLICT
--   - pg_stat_statements: query performance tracking extension
-- =============================================================================

-- Enable useful extensions
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";    -- uuid_generate_v4()
CREATE EXTENSION IF NOT EXISTS "pg_stat_statements";  -- query performance tracking

-- =============================================================================
-- DIMENSION TABLES (reference data — slow-changing)
-- =============================================================================

-- CUSTOMERS TABLE
-- In a real pipeline, customers are created by a separate registration service
-- and synced to RDS via CDC (Change Data Capture from the application DB).
-- Here we pre-populate with seed data from the data generator.
CREATE TABLE IF NOT EXISTS customers (
    customer_id     INTEGER         PRIMARY KEY,
    email           VARCHAR(255)    NOT NULL UNIQUE,
    full_name       VARCHAR(255)    NOT NULL,
    country         CHAR(2)         NOT NULL DEFAULT 'US',
    city            VARCHAR(100),
    segment         VARCHAR(50)     NOT NULL DEFAULT 'standard',
    -- segment: standard | premium | vip
    -- Used for analytical segmentation: "revenue by customer segment"

    registration_date   DATE        NOT NULL DEFAULT CURRENT_DATE,
    is_active           BOOLEAN     NOT NULL DEFAULT TRUE,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Index on segment: Glue ETL and Athena queries frequently filter/group by segment
CREATE INDEX IF NOT EXISTS idx_customers_segment ON customers(segment);
CREATE INDEX IF NOT EXISTS idx_customers_country ON customers(country);

-- PRODUCTS TABLE
-- Denormalised slightly — we store category here so JOIN with orders gives
-- category information without needing a third table.
CREATE TABLE IF NOT EXISTS products (
    product_id      INTEGER         PRIMARY KEY,
    name            VARCHAR(255)    NOT NULL,
    category        VARCHAR(100)    NOT NULL,
    base_price      NUMERIC(10, 2)  NOT NULL,
    -- NUMERIC(10,2): up to 99,999,999.99 — exact, no floating point errors
    -- Never use FLOAT or DOUBLE for monetary values. IEEE 754 floating point
    -- cannot represent 0.10 exactly → 0.10 + 0.20 = 0.30000000000000004
    -- NUMERIC stores values exactly (base-10 arithmetic).

    is_active       BOOLEAN         NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_products_category ON products(category);

-- =============================================================================
-- FACT TABLE — ORDERS
-- =============================================================================
-- The primary fact table. Every row is one order event from Kinesis.
-- This is an APPEND-ONLY table in spirit — we update status but never delete.
--
-- NUMERIC vs FLOAT for prices:
--   FLOAT: 99.99 might be stored as 99.9900000000000091 (binary approximation)
--   NUMERIC(10,2): stored exactly as 99.99, always.
--   Rule: any column that appears in a SUM(), AVG(), or financial calculation
--   must be NUMERIC. Use FLOAT only for scientific measurements (ML features,
--   coordinates, approximate statistics).
CREATE TABLE IF NOT EXISTS orders (
    -- Primary key: UUID from the producer (data_generator.py)
    -- UUID as PK avoids hot spots in distributed inserts (vs SERIAL/BIGINT
    -- which creates a single incrementing sequence — bottleneck at high write rates).
    -- Trade-off: UUID PK indexes are slightly larger than integer PKs.
    order_id            UUID            PRIMARY KEY DEFAULT uuid_generate_v4(),

    -- Foreign keys with SET NULL on delete: if a customer/product is deleted,
    -- historical orders are preserved (order_id is the key), just with null FK.
    customer_id         INTEGER         REFERENCES customers(customer_id) ON DELETE SET NULL,
    product_id          INTEGER         REFERENCES products(product_id) ON DELETE SET NULL,

    -- Denormalised fields (copied from product at time of order)
    -- WHY denormalise? If product name changes, historical orders should still
    -- show the name the customer saw when they ordered.
    product_name        VARCHAR(255),
    category            VARCHAR(100),

    -- Financials — all NUMERIC(12,2) for exact arithmetic
    quantity            INTEGER         NOT NULL CHECK (quantity > 0),
    unit_price          NUMERIC(12, 2)  NOT NULL CHECK (unit_price >= 0),
    discount_pct        NUMERIC(5, 4)   NOT NULL DEFAULT 0,  -- e.g., 0.1500 = 15%
    discount_amount     NUMERIC(12, 2)  NOT NULL DEFAULT 0,
    tax_amount          NUMERIC(12, 2)  NOT NULL DEFAULT 0,
    total_amount        NUMERIC(12, 2)  NOT NULL CHECK (total_amount >= 0),

    -- Status — use CHECK constraint to enforce valid values at DB level
    status              VARCHAR(50)     NOT NULL
                            CHECK (status IN ('pending','confirmed','processing',
                                              'shipped','delivered','cancelled','refunded')),

    -- Timestamps — always TIMESTAMPTZ (timezone-aware), never plain TIMESTAMP
    -- Plain TIMESTAMP stores no timezone — ambiguous across DST changes.
    -- TIMESTAMPTZ stores UTC internally, displays in session timezone.
    -- For data pipelines that run globally: always use TIMESTAMPTZ.
    created_at          TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ     NOT NULL DEFAULT NOW(),

    -- Shipping
    shipping_country    CHAR(2),
    shipping_city       VARCHAR(100),

    -- Metadata
    schema_version      VARCHAR(10)     NOT NULL DEFAULT '1.0'
);

-- ── Indexes ──────────────────────────────────────────────────────────────────
-- Index selection rule: create indexes for columns that appear in:
--   WHERE clauses (filtering), JOIN conditions, ORDER BY, GROUP BY
-- Don't index everything — each index adds overhead to INSERT/UPDATE.

-- Most common analytical query: "orders by customer"
CREATE INDEX IF NOT EXISTS idx_orders_customer_id ON orders(customer_id);

-- "orders by date range" — Athena/Glue will use this via RDS-to-S3 pattern
CREATE INDEX IF NOT EXISTS idx_orders_created_at ON orders(created_at DESC);

-- "orders by status" — operational queries: "show all pending orders"
CREATE INDEX IF NOT EXISTS idx_orders_status ON orders(status);

-- "orders by category" — "what categories sell most this month?"
CREATE INDEX IF NOT EXISTS idx_orders_category ON orders(category);

-- Composite index: category + date — for "revenue by category per day" queries
-- A composite index (a, b) is used for queries on (a), (a, b), but NOT (b) alone.
CREATE INDEX IF NOT EXISTS idx_orders_category_date
    ON orders(category, created_at DESC);

-- =============================================================================
-- EVENT SOURCING TABLE — ORDER EVENTS
-- =============================================================================
-- ORDER EVENTS vs ORDERS — why both?
--   orders table: current state of each order (one row per order, updated on status change)
--   order_events table: full history of every state transition
--
-- Why event sourcing matters:
--   "When did order X move from 'confirmed' to 'shipped'?"
--   → Not answerable from orders table alone (updated_at only shows LAST change)
--   → Answerable from order_events: look up all events for order X, find the
--     event where event_type='status.changed' and new_status='shipped'
--
-- This is the event sourcing pattern: store facts (immutable events), derive
-- state from the event log. Enables:
--   - Full audit trail (GDPR compliance, dispute resolution)
--   - Time-travel queries ("what was the state of order X at noon yesterday?")
--   - Event replay ("re-run our revenue calculation using different logic")
CREATE TABLE IF NOT EXISTS order_events (
    event_id        BIGSERIAL       PRIMARY KEY,
    -- BIGSERIAL: auto-incrementing integer (up to 9.2 quintillion)
    -- For event tables, SERIAL (not UUID) is fine — events are always inserted
    -- in order, so a sequential integer makes chronological sorting natural.

    order_id        UUID            NOT NULL,
    event_type      VARCHAR(100)    NOT NULL,  -- 'order.created', 'status.changed', etc.
    status          VARCHAR(50),               -- status at time of event

    -- Optional metadata — JSON for flexibility (schema evolves without ALTER TABLE)
    -- Use JSONB (binary JSON) not JSON: JSONB is indexed, JSON is raw string.
    metadata        JSONB,

    recorded_at     TIMESTAMPTZ     NOT NULL DEFAULT NOW(),

    UNIQUE (order_id, event_type, status)
    -- Idempotency constraint: same (order_id, event_type, status) can't be inserted twice.
    -- ON CONFLICT DO NOTHING in the Lambda insert handles duplicate Kinesis deliveries.
);

CREATE INDEX IF NOT EXISTS idx_order_events_order_id ON order_events(order_id);
CREATE INDEX IF NOT EXISTS idx_order_events_recorded_at ON order_events(recorded_at DESC);

-- =============================================================================
-- ANALYTICAL VIEWS — pre-defined SQL for common queries
-- =============================================================================
-- Views are virtual tables — they store a SELECT query, not data.
-- Querying a view = executing the underlying SELECT.
-- Benefits: hide complexity, enforce consistent query logic across users/tools.

-- Daily revenue summary
CREATE OR REPLACE VIEW daily_revenue AS
SELECT
    DATE(created_at AT TIME ZONE 'UTC')         AS order_date,
    COUNT(*)                                     AS order_count,
    COUNT(DISTINCT customer_id)                  AS unique_customers,
    ROUND(SUM(total_amount), 2)                  AS total_revenue,
    ROUND(AVG(total_amount), 2)                  AS avg_order_value,
    ROUND(SUM(discount_amount), 2)               AS total_discounts,
    ROUND(SUM(discount_amount) / NULLIF(SUM(total_amount + discount_amount), 0) * 100, 1)
                                                 AS discount_rate_pct
FROM orders
WHERE status NOT IN ('cancelled', 'refunded')
GROUP BY 1
ORDER BY 1 DESC;

-- Revenue by category with rank
CREATE OR REPLACE VIEW category_performance AS
SELECT
    category,
    COUNT(*)                                     AS order_count,
    ROUND(SUM(total_amount), 2)                  AS total_revenue,
    ROUND(AVG(total_amount), 2)                  AS avg_order_value,
    RANK() OVER (ORDER BY SUM(total_amount) DESC) AS revenue_rank
FROM orders
WHERE status NOT IN ('cancelled', 'refunded')
  AND created_at >= NOW() - INTERVAL '30 days'
GROUP BY category
ORDER BY total_revenue DESC;

-- Customer lifetime value (simple)
CREATE OR REPLACE VIEW customer_ltv AS
SELECT
    c.customer_id,
    c.full_name,
    c.segment,
    c.country,
    COUNT(o.order_id)                            AS total_orders,
    ROUND(SUM(o.total_amount), 2)                AS lifetime_value,
    ROUND(AVG(o.total_amount), 2)                AS avg_order_value,
    MIN(o.created_at)                            AS first_order_date,
    MAX(o.created_at)                            AS last_order_date,
    NOW() - MAX(o.created_at)                    AS days_since_last_order
FROM customers c
LEFT JOIN orders o ON c.customer_id = o.customer_id
    AND o.status NOT IN ('cancelled', 'refunded')
GROUP BY c.customer_id, c.full_name, c.segment, c.country
ORDER BY lifetime_value DESC NULLS LAST;

-- =============================================================================
-- SEED DATA — dimension tables
-- =============================================================================
-- Insert seed customers. In production this would be populated by a CDC
-- pipeline from the application database.
INSERT INTO customers (customer_id, email, full_name, country, city, segment)
SELECT
    i,
    'customer_' || i || '@example.com',
    'Customer ' || i,
    (ARRAY['US','GB','DE','CA','AU','FR','JP','BR'])[1 + (i % 8)],
    (ARRAY['New York','London','Berlin','Toronto','Sydney','Paris','Tokyo','São Paulo'])[1 + (i % 8)],
    (ARRAY['standard','premium','vip'])[1 + (i % 3)]
FROM generate_series(1, 1000) AS s(i)
ON CONFLICT (customer_id) DO NOTHING;

INSERT INTO products (product_id, name, category, base_price)
VALUES
    (1,  'Wireless Headphones',    'electronics',  89.99),
    (2,  'Running Shoes',          'apparel',       74.99),
    (3,  'Coffee Maker',           'home',         129.99),
    (4,  'Python Cookbook',        'books',         39.99),
    (5,  'Yoga Mat',               'fitness',       34.99),
    (6,  'Mechanical Keyboard',    'electronics',  149.99),
    (7,  'Stainless Water Bottle', 'home',          24.99),
    (8,  'Noise Cancelling Buds',  'electronics',  199.99),
    (9,  'Denim Jacket',           'apparel',       89.99),
    (10, 'Blender Pro',            'home',          79.99)
ON CONFLICT (product_id) DO NOTHING;
