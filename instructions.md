# Claude Code Prompt: Local Data Engineering Learning Project
## E-commerce Sales Pipeline — Zero Cost, Fully Local

---

> **How to use this prompt:**
> Open Claude Code in your terminal (`claude` command) and paste each section
> as a separate message, in order. Each section is a self-contained instruction.
> Read the "Learning checkpoint" at the end of each section BEFORE moving on —
> it tells you exactly what to understand before asking Claude Code to continue.

---

## SECTION 0 — Project overview (read before starting)

Paste this first so Claude Code understands the full scope:

```
I am building a fully local data engineering learning project from scratch.
The project simulates an e-commerce company that receives daily sales CSV
files. I want to build a pipeline that ingests them, validates data quality,
transforms the data through three layers (raw → staging → analytics), and
produces a reporting table I can query.

My learning goals, in order of priority:
1. Understand and write DDL (CREATE, ALTER, DROP, constraints)
2. Understand and write DML (INSERT, UPDATE, DELETE, upsert/MERGE patterns)
3. Understand and write DCL (GRANT, REVOKE, CREATE ROLE)
4. Understand and write TCL (BEGIN, COMMIT, ROLLBACK, SAVEPOINT)
5. Build an Airflow DAG and understand what a DAG is
6. Implement a medallion architecture (raw → staging → analytics schemas)
7. Write data quality checks that fail the pipeline on bad data
8. Understand partitioning, window functions, and incremental loading
9. Connect Metabase locally and build a dashboard

Tech stack — all free and local:
- PostgreSQL (local install)
- Python 3.10+ with psycopg2, pandas, faker
- Apache Airflow 2.x (Docker Compose)
- Metabase (Docker, free open source)
- dbt Core (optional, introduce in phase 4)
- I must have deployed cloud services. I have AWS $100 in credits 

Please confirm you understand the scope and wait for my first instruction.
```

---

## SECTION 1 — Environment setup

```
Set up my local development environment for this project. Do the following,
explaining each step so I understand WHY each tool is needed:

1. Create a project directory structure:
   ecommerce_pipeline/
   ├── data/
   │   └── raw/            # raw CSV files land here
   ├── sql/
   │   ├── ddl/            # CREATE TABLE scripts
   │   ├── dml/            # INSERT / UPDATE / upsert scripts
   │   ├── dcl/            # GRANT / REVOKE / role scripts
   │   └── tcl/            # transaction wrapper examples
   ├── scripts/
   │   ├── generate_data.py    # synthetic data generator
   │   └── ingest.py           # CSV → PostgreSQL loader
   ├── dags/               # Airflow DAG files
   ├── tests/              # data quality check scripts
   ├── docker-compose.yml  # Airflow + Metabase
   └── README.md

2. Write a docker-compose.yml that starts:
   - PostgreSQL 15 (port 5432, user=pipeline, password=pipeline, db=ecommerce)
   - Apache Airflow 2.x (webserver on port 8080, scheduler, and worker)
   - Metabase (port 3000)
   All services must share a network so Airflow can reach PostgreSQL.

3. Write a requirements.txt for Python dependencies:
   psycopg2-binary, pandas, faker, apache-airflow (note: Airflow in Docker
   already has its own deps — explain the distinction).

4. Write a generate_data.py script using the Faker library that generates
   realistic synthetic CSV files into data/raw/ with this structure:

   orders.csv:
     order_id (UUID), customer_id (int), product_id (int),
     order_date (YYYY-MM-DD), quantity (int 1-10),
     unit_price (float), status (pending/shipped/delivered/cancelled),
     created_at (timestamp)

   customers.csv:
     customer_id (int), first_name, last_name, email, city, country,
     signup_date (YYYY-MM-DD), created_at (timestamp)

   products.csv:
     product_id (int), name, category (Electronics/Clothing/Books/Home),
     base_price (float), created_at (timestamp)

   Generate 1000 orders, 200 customers, 50 products.
   Add intentional dirty data: 5% NULL emails, 2% duplicate order_ids,
   3% negative unit_price values — I need these to practice data quality checks.

5. Write a README.md that explains how to:
   - Start all services: docker-compose up -d
   - Run the data generator: python scripts/generate_data.py
   - Access Airflow UI: http://localhost:8080
   - Access Metabase: http://localhost:3000

After creating all files, show me the full directory tree.
```

**Learning checkpoint — understand these before moving on:**
- What is Docker Compose and why are we running Airflow inside it?
- Why do we generate dirty data intentionally?
- What is the difference between a schema and a database in PostgreSQL?

---

## SECTION 2 — DDL: Database schema design

```
Now implement the full DDL layer. I want to learn Data Definition Language
deeply, so explain every decision.

Create sql/ddl/01_create_schemas.sql:
  CREATE three schemas inside the ecommerce database:
  - raw      (untouched source data, exactly as it arrived)
  - staging  (cleaned, typed, validated data)
  - analytics (aggregated KPIs and reporting tables)
  Explain what a schema is vs a database vs a table.

Create sql/ddl/02_raw_tables.sql:
  All columns in raw tables should be TEXT type.
  Explain WHY: raw layer preserves source data without casting.
  Tables: raw.orders, raw.customers, raw.products
  Add a load_id (UUID) and loaded_at (TIMESTAMP) metadata column to each.

Create sql/ddl/03_staging_tables.sql:
  Now apply proper types, NOT NULL constraints, CHECK constraints,
  PRIMARY KEYs, and FOREIGN KEYs.
  
  staging.customers:
    customer_id SERIAL PRIMARY KEY,
    first_name VARCHAR(100) NOT NULL,
    last_name  VARCHAR(100) NOT NULL,
    email      VARCHAR(255) UNIQUE NOT NULL,
    city       VARCHAR(100),
    country    VARCHAR(100),
    signup_date DATE NOT NULL,
    created_at  TIMESTAMP NOT NULL,
    _loaded_at  TIMESTAMP DEFAULT NOW()

  staging.products:
    product_id   SERIAL PRIMARY KEY,
    name         VARCHAR(255) NOT NULL,
    category     VARCHAR(50) CHECK (category IN ('Electronics','Clothing','Books','Home')),
    base_price   NUMERIC(10,2) CHECK (base_price >= 0),
    created_at   TIMESTAMP NOT NULL,
    _loaded_at   TIMESTAMP DEFAULT NOW()

  staging.orders:
    order_id    UUID PRIMARY KEY,
    customer_id INT NOT NULL REFERENCES staging.customers(customer_id),
    product_id  INT NOT NULL REFERENCES staging.products(product_id),
    order_date  DATE NOT NULL,
    quantity    INT NOT NULL CHECK (quantity > 0),
    unit_price  NUMERIC(10,2) NOT NULL CHECK (unit_price >= 0),
    total_price NUMERIC(10,2) GENERATED ALWAYS AS (quantity * unit_price) STORED,
    status      VARCHAR(20) CHECK (status IN ('pending','shipped','delivered','cancelled')),
    created_at  TIMESTAMP NOT NULL,
    _loaded_at  TIMESTAMP DEFAULT NOW()

Create sql/ddl/04_analytics_tables.sql:
  analytics.daily_revenue:
    report_date    DATE PRIMARY KEY,
    total_orders   INT,
    total_revenue  NUMERIC(12,2),
    avg_order_value NUMERIC(10,2),
    top_category   VARCHAR(50),
    updated_at     TIMESTAMP DEFAULT NOW()

  analytics.customer_summary:
    customer_id     INT PRIMARY KEY,
    total_orders    INT,
    total_spent     NUMERIC(12,2),
    first_order_date DATE,
    last_order_date  DATE,
    days_since_last_order INT,
    updated_at      TIMESTAMP DEFAULT NOW()

Create sql/ddl/05_indexes.sql:
  Add indexes on: staging.orders(order_date), staging.orders(customer_id),
  staging.orders(product_id), staging.orders(status).
  Explain: what is an index, when does it help, when does it hurt?

Create sql/ddl/06_alter_examples.sql:
  Show me ALTER TABLE examples:
  - Add a new column (discount_pct NUMERIC(5,2) DEFAULT 0)
  - Rename a column
  - Change a column type
  - Add a constraint after creation
  - Drop a constraint
  Explain when you'd use each in a real job.

Write a Python script scripts/run_ddl.py that connects to PostgreSQL using
psycopg2 and runs all six SQL files in order, with error handling.
```

**Learning checkpoint — understand these before moving on:**
- Why do raw tables use TEXT for every column?
- What is a GENERATED ALWAYS AS STORED column and when is it useful?
- What is the difference between PRIMARY KEY and UNIQUE constraint?
- Why do we create indexes after inserting data, not before?

---

## SECTION 3 — DML: Loading and manipulating data

```
Now implement the full DML layer. I want to understand every pattern used
in production data engineering.

Create sql/dml/01_insert_raw.sql:
  Show a basic INSERT INTO raw.orders SELECT ... FROM a hypothetical
  staging table. Explain INSERT vs INSERT INTO ... SELECT vs COPY.
  Also show the PostgreSQL COPY command syntax for loading CSVs directly.

Create sql/dml/02_upsert_staging.sql:
  This is the most important DML pattern. Write an upsert (INSERT ... ON
  CONFLICT DO UPDATE) for each staging table.
  
  For staging.orders, if the order_id already exists:
  - Update quantity, status, unit_price if they changed
  - Never update order_id, customer_id, created_at
  - Always update _loaded_at to NOW()
  
  Explain: why do we need upserts? What happens if the pipeline re-runs?
  What is idempotency and why does every pipeline task need it?

Create sql/dml/03_update_patterns.sql:
  Show three UPDATE patterns used in data engineering:
  1. Simple UPDATE: mark all orders older than 90 days with status='archived'
  2. UPDATE with JOIN (UPDATE ... FROM): update customer total_spent
     by joining with orders
  3. UPDATE with CTE: use a WITH clause to compute values first, then update
  Explain when to use each pattern.

Create sql/dml/04_delete_patterns.sql:
  Show:
  1. Hard delete: DELETE rows that match a condition
  2. Soft delete: instead of deleting, set a deleted_at timestamp column
  3. Bulk delete with a subquery
  Explain: why do most data warehouses prefer soft deletes over hard deletes?

Create sql/dml/05_scd_type2.sql:
  Implement Slowly Changing Dimension Type 2 for customers:
  - Add columns: is_current BOOLEAN DEFAULT TRUE, valid_from DATE, valid_to DATE
  - When a customer's email or city changes, close the old record (set
    is_current=FALSE, valid_to=today) and insert a new row (is_current=TRUE)
  - Write the SQL that does this as an upsert
  Explain: what is SCD Type 2 and why is it used instead of just updating?

Create scripts/ingest.py:
  A Python script using psycopg2 that:
  1. Reads the three CSVs from data/raw/ using pandas
  2. Validates each row (skip rows with NULL order_id, log them)
  3. Loads raw tables first using COPY (fastest method)
  4. Runs the staging upserts for each table
  5. Logs row counts before and after to stdout
  Wrap the entire thing in a single database transaction (explained next
  section) — for now, use a placeholder comment.
```

**Learning checkpoint — understand these before moving on:**
- What does "idempotent" mean? Run your ingest.py twice and verify the row count does not double.
- What is the difference between DELETE and TRUNCATE?
- Why does SCD Type 2 INSERT a new row instead of updating the existing one?

---

## SECTION 4 — DCL: Roles and permissions

```
Implement the full DCL layer. I want to understand PostgreSQL's permission
system as used in real data teams.

Create sql/dcl/01_create_roles.sql:
  CREATE four roles that mirror a real data team:
  
  pipeline_writer:
    - Can CONNECT to the ecommerce database
    - Can INSERT, UPDATE, DELETE in raw and staging schemas
    - Cannot SELECT from analytics schema
    - Cannot CREATE or DROP tables
  
  analyst_reader:
    - Can CONNECT to the ecommerce database
    - Can SELECT from staging and analytics schemas only
    - Cannot INSERT, UPDATE, DELETE anything
    - Cannot see raw schema
  
  dbt_transformer:
    - Can SELECT from staging schema
    - Can INSERT, UPDATE, DELETE in analytics schema
    - Cannot touch raw schema
  
  admin_user:
    - Full access to all schemas
    - Can CREATE and DROP tables
    - Can GRANT and REVOKE from other roles

Create sql/dcl/02_grant_permissions.sql:
  Write all the GRANT statements for the four roles above.
  Use schema-level grants (GRANT USAGE ON SCHEMA) AND table-level grants.
  Also write GRANT statements for future tables using ALTER DEFAULT PRIVILEGES.
  Explain: what is the difference between GRANT USAGE ON SCHEMA and
  GRANT SELECT ON ALL TABLES IN SCHEMA?

Create sql/dcl/03_revoke_examples.sql:
  Show:
  1. REVOKE a specific privilege from a role
  2. REVOKE all privileges and start over
  3. How to check what permissions a role currently has (using information_schema)
  Write a SQL query that lists all role permissions in the database.

Create sql/dcl/04_create_users.sql:
  Create actual database users (LOGIN roles) and assign them to the roles:
  CREATE USER airflow_user WITH PASSWORD 'airflow123';
  GRANT pipeline_writer TO airflow_user;
  
  CREATE USER analyst WITH PASSWORD 'analyst123';
  GRANT analyst_reader TO analyst;
  
  Explain: what is the difference between a ROLE and a USER in PostgreSQL?

Create sql/dcl/05_row_level_security.sql:
  As a bonus concept, implement Row Level Security (RLS):
  Enable RLS on staging.orders.
  Create a policy that allows analyst_reader to only see orders where
  status = 'delivered'.
  Explain: when would you use RLS in a real company?
```

**Learning checkpoint — understand these before moving on:**
- Why does the pipeline user NOT need SELECT on analytics? Think about the flow.
- What happens if you GRANT on a table that doesn't exist yet? Why does ALTER DEFAULT PRIVILEGES solve this?
- Log in as analyst_user and try to DELETE a row. Observe the error. Understand it.

---

## SECTION 5 — TCL: Transactions

```
Implement the TCL layer and update the ingest script to be fully transactional.

Create sql/tcl/01_transaction_basics.sql:
  Write and explain these TCL commands with real examples from our project:
  
  BEGIN:         starts a transaction block
  COMMIT:        makes all changes permanent
  ROLLBACK:      undoes all changes since BEGIN
  SAVEPOINT:     creates a named checkpoint inside a transaction
  ROLLBACK TO:   reverts to a savepoint without rolling back everything
  RELEASE SAVEPOINT: removes a savepoint (commits work up to that point)
  
  Show a complete example: begin a transaction, insert 10 orders, create a
  savepoint, try an invalid insert (violates a CHECK constraint), rollback
  to savepoint, then commit the valid 10 rows.

Create sql/tcl/02_transaction_isolation.sql:
  Explain and demonstrate the four isolation levels:
  READ UNCOMMITTED, READ COMMITTED, REPEATABLE READ, SERIALIZABLE
  Show which level PostgreSQL uses by default and WHY that matters for pipelines.
  Show a dirty read scenario and explain how the default level prevents it.

Update scripts/ingest.py to wrap the full pipeline in transactions:
  Structure it like this (using psycopg2):
  
  conn = psycopg2.connect(...)
  conn.autocommit = False
  try:
      with conn.cursor() as cur:
          # Step 1: load raw tables
          load_raw(cur)
          conn.execute("SAVEPOINT after_raw")
          
          # Step 2: validate data quality (raises exception if checks fail)
          validate_data(cur)
          conn.execute("SAVEPOINT after_validation")
          
          # Step 3: upsert staging
          upsert_staging(cur)
          
      conn.commit()
      print("Pipeline completed successfully")
  except DataQualityError as e:
      conn.execute("ROLLBACK TO after_raw")  # keep raw, discard staging
      conn.commit()
      print(f"Data quality failed: {e}")
  except Exception as e:
      conn.rollback()  # rollback everything
      print(f"Pipeline failed: {e}")
  finally:
      conn.close()
  
  Explain: why do we ROLLBACK TO after_raw instead of full ROLLBACK when
  data quality fails? What is the benefit of keeping the raw data even
  when staging fails?
```

**Learning checkpoint — understand these before moving on:**
- What is the ACID acronym and what does each letter mean?
- Run the ingest script and force a data quality failure (break a CSV row). Verify that the raw table has data but staging does not.

---

## SECTION 6 — Airflow DAG: Orchestration

```
Now build the Airflow DAG that orchestrates the full pipeline.

Create dags/ecommerce_pipeline.py:

  The DAG should:
  - Run daily (schedule_interval='@daily')
  - Have dag_id='ecommerce_daily_pipeline'
  - Start from 30 days ago (so we can backfill)
  - Have max_active_runs=1 (prevent overlapping runs)
  - Have email_on_failure=False (we'll use logging instead)

  Tasks in this order (use PythonOperator for all):
  
  t1: generate_data
    - Calls generate_data.py with yesterday's date as a parameter
    - Saves to data/raw/YYYY-MM-DD/orders.csv etc.
  
  t2: run_ddl (depends on t1)
    - Runs run_ddl.py to ensure all tables exist (idempotent: uses
      CREATE TABLE IF NOT EXISTS)
  
  t3: ingest_raw (depends on t2)
    - Loads CSVs into raw schema
    - Logs row count to Airflow XCom so downstream tasks can access it
  
  t4: validate_data (depends on t3)
    - Runs data quality checks (next section)
    - Reads expected row count from XCom
    - Raises AirflowException if checks fail (this marks the DAG run as FAILED)
  
  t5: upsert_staging (depends on t4)
    - Runs staging upserts
  
  t6: transform_analytics (depends on t5)
    - Runs the analytics aggregations
  
  t7: data_quality_final (depends on t6)
    - Final check: verify analytics tables updated correctly
  
  Set dependencies using the >> operator:
  t1 >> t2 >> t3 >> t4 >> t5 >> t6 >> t7

  Explain:
  - What is a DAG? Why must it be acyclic?
  - What is an Operator in Airflow?
  - What is XCom and when should you use it?
  - What does backfill mean and how do you trigger it from the CLI?
  - What is the difference between execution_date and run_date?

Create dags/analytics_refresh.py:
  A second DAG that runs every hour (schedule='0 * * * *') and only
  refreshes the analytics layer without re-ingesting.
  This teaches: when to separate concerns into multiple DAGs.
```

**Learning checkpoint — understand these before moving on:**
- Open the Airflow UI at localhost:8080. Find your DAG. Trigger it manually.
- Click on a task instance. Read the logs. Understand what succeeded and what failed.
- What is the Graph View showing you? How is it different from the Tree View?

---

## SECTION 7 — Data quality checks

```
Build a comprehensive data quality checking module.

Create tests/data_quality.py:
  A Python class DataQualityChecker that connects to PostgreSQL and runs
  checks. Each check returns (passed: bool, message: str, details: dict).
  
  Implement these checks with their exact SQL:

  1. check_row_count(table, expected_min):
     SELECT COUNT(*) FROM {table}
     Fail if count < expected_min.
     Use case: ensure the ingest actually loaded data.
  
  2. check_null_rate(table, column, max_null_pct):
     SELECT COUNT(*) FILTER (WHERE {column} IS NULL) * 100.0 / COUNT(*)
     FROM {table}
     Fail if null rate > max_null_pct.
     Use case: email column should never be >1% null in staging.
  
  3. check_duplicate_primary_key(table, pk_column):
     SELECT {pk_column}, COUNT(*) FROM {table}
     GROUP BY {pk_column} HAVING COUNT(*) > 1
     Fail if any rows returned.
  
  4. check_referential_integrity(child_table, fk_col, parent_table, pk_col):
     SELECT COUNT(*) FROM {child_table} c
     LEFT JOIN {parent_table} p ON c.{fk_col} = p.{pk_col}
     WHERE p.{pk_col} IS NULL
     Fail if count > 0. Use case: every order must have a valid customer.
  
  5. check_value_range(table, column, min_val, max_val):
     SELECT COUNT(*) FROM {table}
     WHERE {column} < {min_val} OR {column} > {max_val}
     Fail if count > 0. Use case: unit_price must be 0–10000.
  
  6. check_freshness(table, timestamp_col, max_hours):
     SELECT MAX({timestamp_col}) FROM {table}
     Fail if MAX is older than max_hours ago.
     Use case: catch silent pipeline failures where no data loaded.
  
  7. check_category_distribution(table, column, allowed_values):
     SELECT DISTINCT {column} FROM {table}
     WHERE {column} NOT IN ({allowed_values})
     Fail if any unexpected values.

  Write a run_all_checks() method that runs all checks and prints a summary:
  ✓ PASS  row_count on raw.orders: 1000 rows (min: 500)
  ✗ FAIL  null_rate on staging.customers.email: 8.2% (max: 1%)
  ...
  2 checks failed. Pipeline halted.

  Integrate this into the Airflow DAG task t4.

Create tests/test_data_quality.py:
  Unit tests using pytest that mock the database connection and verify
  each check correctly returns PASS/FAIL for known inputs.
```

**Learning checkpoint — understand these before moving on:**
- Run the checks against your generated data. You SHOULD see failures on email null rate and negative prices — that's the dirty data we added intentionally.
- Now fix one issue in the raw data and re-run. Understand why the staging upsert is idempotent.

---

## SECTION 8 — Analytics transformations & SQL concepts

```
Build the analytics transformation layer and teach advanced SQL patterns.

Create sql/dml/06_analytics_transforms.sql:
  
  Transform 1 — daily_revenue (INSERT ... ON CONFLICT DO UPDATE):
  
  INSERT INTO analytics.daily_revenue
  SELECT
    o.order_date                              AS report_date,
    COUNT(*)                                  AS total_orders,
    SUM(o.total_price)                        AS total_revenue,
    AVG(o.total_price)                        AS avg_order_value,
    MODE() WITHIN GROUP (ORDER BY p.category) AS top_category,
    NOW()                                     AS updated_at
  FROM staging.orders o
  JOIN staging.products p ON o.product_id = p.product_id
  WHERE o.status = 'delivered'
    AND o.order_date = CURRENT_DATE - INTERVAL '1 day'  -- yesterday only
  GROUP BY o.order_date
  ON CONFLICT (report_date) DO UPDATE SET
    total_orders    = EXCLUDED.total_orders,
    total_revenue   = EXCLUDED.total_revenue,
    avg_order_value = EXCLUDED.avg_order_value,
    top_category    = EXCLUDED.top_category,
    updated_at      = NOW();
  
  Transform 2 — customer_summary with window functions:
  
  WITH ranked_orders AS (
    SELECT
      o.*,
      p.category,
      ROW_NUMBER() OVER (PARTITION BY o.customer_id ORDER BY o.order_date) AS order_rank,
      LAG(o.order_date)  OVER (PARTITION BY o.customer_id ORDER BY o.order_date) AS prev_order_date,
      LEAD(o.order_date) OVER (PARTITION BY o.customer_id ORDER BY o.order_date) AS next_order_date
    FROM staging.orders o
    JOIN staging.products p ON o.product_id = p.product_id
    WHERE o.status != 'cancelled'
  )
  INSERT INTO analytics.customer_summary
  SELECT
    customer_id,
    COUNT(*)                                AS total_orders,
    SUM(total_price)                        AS total_spent,
    MIN(order_date)                         AS first_order_date,
    MAX(order_date)                         AS last_order_date,
    CURRENT_DATE - MAX(order_date)          AS days_since_last_order,
    NOW()                                   AS updated_at
  FROM ranked_orders
  GROUP BY customer_id
  ON CONFLICT (customer_id) DO UPDATE SET
    total_orders          = EXCLUDED.total_orders,
    total_spent           = EXCLUDED.total_spent,
    last_order_date       = EXCLUDED.last_order_date,
    days_since_last_order = EXCLUDED.days_since_last_order,
    updated_at            = NOW();
  
  After writing the SQL, explain each of these concepts used above:
  
  - ROW_NUMBER() vs RANK() vs DENSE_RANK()
  - LAG() and LEAD() and their use in churn analysis
  - PARTITION BY vs GROUP BY — when to use each
  - MODE() WITHIN GROUP — what is an ordered-set aggregate?
  - CTE (WITH clause) vs subquery — performance and readability tradeoffs
  - EXCLUDED keyword in ON CONFLICT — what does it refer to?

Create sql/dml/07_incremental_vs_full.sql:
  Write two versions of the daily_revenue transform:
  Version A: FULL LOAD — truncate and rebuild the entire analytics table
  Version B: INCREMENTAL — only process yesterday's data (as above)
  
  Show a EXPLAIN ANALYZE of both on 1 year of data.
  Explain: when do you use full load vs incremental in production?
```

**Learning checkpoint — understand these before moving on:**
- Write a query yourself (without Claude's help) using a window function to find each customer's running total spend over time.
- Explain in your own words why we use INCREMENTAL loading for analytics.

---

## SECTION 9 — Partitioning

```
Add table partitioning to the staging.orders table.

Create sql/ddl/07_partitioning.sql:
  
  1. Recreate staging.orders as a partitioned table:
     CREATE TABLE staging.orders (... ) PARTITION BY RANGE (order_date);
  
  2. Create monthly partitions for the past 6 months and next 3 months:
     CREATE TABLE staging.orders_2024_01 PARTITION OF staging.orders
       FOR VALUES FROM ('2024-01-01') TO ('2024-02-01');
     ... (repeat for each month)
  
  3. Create a default partition to catch any out-of-range rows:
     CREATE TABLE staging.orders_default PARTITION OF staging.orders DEFAULT;
  
  4. Show how to automate partition creation with a PL/pgSQL function that
     creates next month's partition if it doesn't exist.
  
  5. Run EXPLAIN ANALYZE on:
     SELECT * FROM staging.orders WHERE order_date = '2024-03-15'
     
     Show me the output, highlight "Partitions selected: 1 / 9" and explain
     what partition pruning means and why it makes queries faster.
  
  6. Explain:
     - RANGE vs LIST vs HASH partitioning — when to use each
     - What happens to indexes when you partition a table?
     - What is a partition key and how do you choose it?
     - What is the performance cost of partitioning (overhead on inserts)?
```

---

## SECTION 10 — Metabase dashboard

```
Connect Metabase to PostgreSQL and build a learning dashboard.

The Metabase instance is already running at localhost:3000 (from docker-compose).

Write step-by-step instructions (not code — actual UI steps) for:

1. First-time Metabase setup:
   - Create admin account
   - Connect to PostgreSQL: host=postgres, port=5432, db=ecommerce,
     user=analyst (the read-only role from DCL section), password=analyst123
   - Sync database metadata

2. Build these four questions (saved queries in Metabase):
   a. "Daily Revenue — Last 30 Days" (line chart, x=report_date, y=total_revenue)
   b. "Top 10 Customers by Total Spent" (table, sorted desc by total_spent)
   c. "Orders by Status" (pie chart, group by status)
   d. "Revenue by Product Category" (bar chart, from a custom SQL question
      joining staging.orders and staging.products)

3. Create a dashboard called "E-commerce Pipeline Overview" with all four charts.

4. Write a custom SQL question in Metabase that uses a window function:
   SELECT
     customer_id,
     order_date,
     total_price,
     SUM(total_price) OVER (PARTITION BY customer_id ORDER BY order_date)
       AS running_total
   FROM staging.orders
   WHERE status = 'delivered'
   ORDER BY customer_id, order_date;
   Explain what this query shows and why it's useful for business analysis.

5. Set up a Metabase alert: email (or Slack) when daily_revenue.total_revenue
   drops below a threshold. Explain why alerting on data is as important as
   alerting on infrastructure.
```

---

## SECTION 11 — Capstone: put it all together

```
Now that all components are built, do a full end-to-end run and audit.

1. Wipe the database and start fresh:
   DROP SCHEMA raw CASCADE;
   DROP SCHEMA staging CASCADE;
   DROP SCHEMA analytics CASCADE;
   
   Then re-run: scripts/run_ddl.py
   Verify all tables created cleanly.

2. Run the full pipeline manually (not via Airflow yet):
   python scripts/generate_data.py
   python scripts/ingest.py
   python tests/data_quality.py
   
   Fix any failures. Document what you found.

3. Trigger the Airflow DAG manually from the UI.
   Watch all 7 tasks turn green in the Graph View.
   If any fail, read the logs and fix.

4. Simulate a pipeline failure:
   Manually corrupt one CSV (add a negative price to all rows).
   Re-trigger the DAG.
   Verify: raw table loads, but validate_data task fails,
   staging and analytics are NOT updated (transaction rollback worked).
   Fix the data and re-run.

5. Write a EXPLAIN ANALYZE for this query and read the output:
   SELECT c.first_name, c.last_name, SUM(o.total_price) as lifetime_value
   FROM staging.orders o
   JOIN staging.customers c ON o.customer_id = c.customer_id
   WHERE o.status = 'delivered'
   GROUP BY c.customer_id, c.first_name, c.last_name
   ORDER BY lifetime_value DESC
   LIMIT 10;
   
   Explain: Seq Scan vs Index Scan, Hash Join vs Nested Loop,
   what "cost" means, what "actual time" means.

6. Answer these questions yourself (without looking them up) — they confirm
   you have learned the project:
   
   a. Why does the raw schema use TEXT for all columns?
   b. What is the difference between COMMIT and SAVEPOINT?
   c. Why does the analyst role not need INSERT permission?
   d. What makes a pipeline task idempotent?
   e. What would happen if you removed the ON CONFLICT clause from the
      analytics upsert and the DAG ran twice in one day?
   f. Why do we create the analytics.daily_revenue row for "yesterday"
      rather than "today"?
   g. What is partition pruning and why does it speed up queries?
```

---

## Key terms glossary (study these as you build)

| Term | What it means | Where you implement it |
|---|---|---|
| DDL | Defines structure (tables, schemas, constraints) | Section 2 |
| DML | Manipulates data (insert, update, delete) | Section 3 |
| DCL | Controls access (grant, revoke, roles) | Section 4 |
| TCL | Controls transactions (begin, commit, rollback) | Section 5 |
| DAG | Directed Acyclic Graph — tasks with dependencies, no loops | Section 6 |
| Idempotency | Re-running produces the same result | Throughout |
| Upsert | Insert or update if conflict | Section 3 |
| SCD Type 2 | Track history of changes with versioned rows | Section 3 |
| Medallion architecture | Raw → Staging → Analytics layer pattern | Overall structure |
| Partition pruning | Query skips irrelevant partitions automatically | Section 9 |
| XCom | Airflow mechanism for tasks to pass data between each other | Section 6 |
| Window function | SQL function computed over a set of rows without collapsing them | Section 8 |
| Data lineage | Tracing where each piece of data came from | Understand conceptually |
| Backfill | Re-running a DAG for past dates to fill historical data | Section 6 |
| ACID | Atomicity, Consistency, Isolation, Durability — properties of transactions | Section 5 |

---

## How to use Claude Code most effectively

- **After each section:** Ask "explain [concept] in more detail with a real-world example"
- **When something breaks:** Paste the full error message and ask "what does this error mean and how do I fix it"
- **To check understanding:** Ask "quiz me on [topic]" and answer without looking at the code
- **For deeper dives:** Ask "what would this look like in a company with 1 billion rows"
- **For alternatives:** Ask "show me how dbt would replace the sql/dml/06 transforms"