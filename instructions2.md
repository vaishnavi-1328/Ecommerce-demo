# Claude Code Prompt: Cloud Data Engineering Project on AWS
## Real-time E-commerce Streaming Pipeline — Deployable, Demo-able, Under $100

---

> **HOW TO USE THIS DOCUMENT**
> Open Claude Code (`claude` in your terminal). Paste each SECTION as a
> separate message. Read every "Learning checkpoint" before continuing.
> Each section teaches a concept category, not just project steps — the
> questions deliberately go beyond this project to build real understanding.
> Estimated total cost to build + demo repeatedly: $15–$40/month if you
> tear down compute between sessions. Max observed cost for a full demo day:
> ~$8. Budget ceiling if you leave everything running 24/7 for a month: ~$85.

---

## ARCHITECTURE OVERVIEW (read before pasting anything)

```
┌─────────────────── DEMO BUTTON (API Gateway → Lambda) ────────────────┐
│                                                                        │
│  [Click] → Lambda (data generator) → Kinesis Data Streams             │
│                                             │                          │
│                                    Lambda (stream processor)           │
│                                             │                          │
│                             ┌───────────────┼───────────────┐         │
│                             ▼               ▼               ▼         │
│                       S3 (raw)        RDS PostgreSQL    DynamoDB       │
│                             │         (staging/analytics)  (live KPIs) │
│                             ▼                                          │
│                    AWS Glue (batch ETL)                                │
│                             │                                          │
│                             ▼                                          │
│                    S3 (processed/Parquet)                              │
│                             │                                          │
│                             ▼                                          │
│                    Athena (SQL on S3)                                  │
│                                                                        │
│  CloudWatch Dashboard ← all services emit metrics here                 │
│  React frontend (S3 + CloudFront) ← shows live results                │
└────────────────────────────────────────────────────────────────────────┘
```

**AWS services used and why each one:**
- **API Gateway**: HTTP endpoint for the demo trigger button
- **Lambda**: Serverless compute — data generator, stream processor, API handler
- **Kinesis Data Streams**: Real-time event streaming (like Kafka, managed by AWS)
- **S3**: Object storage for raw data lake and processed Parquet files
- **RDS PostgreSQL (db.t3.micro)**: Relational database — DDL/DML/DCL/TCL practice
- **DynamoDB**: NoSQL store for sub-millisecond live KPI reads on the dashboard
- **AWS Glue**: Managed Spark — batch ETL jobs, schema catalog, Parquet conversion
- **Athena**: Serverless SQL engine that queries S3 directly (pay per query)
- **CloudWatch**: Metrics, logs, alarms, dashboard
- **IAM**: Roles, policies, least-privilege access (DCL equivalent in AWS)
- **S3 + CloudFront**: Hosts the React demo dashboard (static, nearly free)
- **AWS CDK (Python)**: Infrastructure as Code — provision everything reproducibly

**Budget breakdown (us-east-1, demo usage pattern):**
| Service | Cost model | Monthly est. |
|---|---|---|
| RDS db.t3.micro | ~$0.017/hr, stop when idle | $4–8 |
| Kinesis (1 shard) | $0.015/shard-hr × hours used | $1–3 |
| Lambda | 1M req free, then $0.20/M | ~$0 |
| S3 | $0.023/GB, minimal data | <$1 |
| Glue | $0.44/DPU-hr, job-triggered only | $1–3 |
| Athena | $5/TB scanned, tiny data | <$1 |
| DynamoDB | 25GB free tier forever | $0 |
| CloudFront | 1TB free tier | $0 |
| API Gateway | 1M calls free/month | $0 |
| CloudWatch | 10 metrics free | $0 |
| **Total** | | **$8–18/month** |

> ⚠️ COST CONTROL RULE: Add a CloudWatch alarm on Day 1 that pages you
> if the daily spend exceeds $5. Tear down RDS and Kinesis between demo
> sessions. Everything else (Lambda, S3, DynamoDB, CloudFront) costs
> nearly nothing at rest.

---

## SECTION 0 — Project scope (paste this first)

```
I am building a cloud data engineering project on AWS that demonstrates
real-time streaming, batch ETL, SQL at every layer, and a live demo
dashboard — all deployable, all under $100 total.

My goals are to LEARN deeply, not just ship code. For every service and
pattern, I want to understand:
- What problem this service solves in the real world
- How it compares to alternatives (e.g., Kinesis vs Kafka vs SQS)
- How it is priced and how to control cost
- What can go wrong and how to monitor it
- How the concept generalises beyond this specific project

Tech stack:
- AWS CDK (Python) for all infrastructure
- Python 3.11 for all application code
- RDS PostgreSQL 15 (db.t3.micro) for relational data
- Kinesis Data Streams (1 shard, provisioned) for streaming
- AWS Lambda for compute (data generator, stream processor, API handler)
- S3 for data lake (raw JSON, processed Parquet)
- AWS Glue for batch ETL and schema catalog
- Athena for serverless SQL on S3
- DynamoDB for live KPI storage (free tier)
- API Gateway for the demo trigger endpoint
- CloudFront + S3 for the React dashboard
- CloudWatch for monitoring and cost alarms

Domain: E-commerce orders, customers, products (same as local project,
now deployed to cloud with real streaming).

Please confirm you understand the full scope and wait for Section 1.
```

---

## SECTION 1 — Infrastructure as Code with AWS CDK

```
Set up the AWS CDK project that will provision ALL infrastructure.
I want to learn Infrastructure as Code (IaC) deeply, not just use the
AWS console. Explain every CDK construct.

1. Bootstrap the CDK project:
   mkdir ecommerce_pipeline && cd ecommerce_pipeline
   python -m venv .venv && source .venv/bin/activate
   pip install aws-cdk-lib constructs boto3 psycopg2-binary pandas faker
   cdk init app --language python

2. Create the following CDK stacks (one file per stack):
   - NetworkingStack   (VPC, subnets, security groups)
   - StorageStack      (S3 buckets, DynamoDB table)
   - DatabaseStack     (RDS PostgreSQL)
   - StreamingStack    (Kinesis Data Stream)
   - ComputeStack      (Lambda functions, IAM roles)
   - GlueStack         (Glue database, crawlers, jobs)
   - ApiStack          (API Gateway, CloudFront distribution)
   - MonitoringStack   (CloudWatch dashboard, alarms, budget)
   
   Explain: what is a CDK Stack? What is a Construct? What is the
   difference between L1, L2, and L3 constructs?

3. NetworkingStack — create:
   - A VPC with 2 public and 2 private subnets across 2 AZs
   - A security group for RDS that allows port 5432 only from Lambda
   - A security group for Lambda
   - A VPC endpoint for S3 (so Lambda→S3 traffic stays in AWS backbone)
   Explain: why does RDS live in a private subnet? What is a VPC endpoint
   and why does it save money and increase security?

4. StorageStack — create:
   - S3 bucket: ecommerce-raw-{account_id} (stores raw JSON events)
   - S3 bucket: ecommerce-processed-{account_id} (stores Parquet)
   - S3 bucket: ecommerce-glue-scripts-{account_id} (stores Glue ETL code)
   - S3 bucket: ecommerce-dashboard-{account_id} (hosts React frontend)
   - Enable versioning on raw and processed buckets
   - Add lifecycle rules: move to S3 Glacier after 90 days, delete after 365
   - DynamoDB table: live_kpis (partition key: metric_name, sort key: timestamp)
     Billing mode: PAY_PER_REQUEST (free tier covers demo usage)
   Explain: what is S3 versioning and when does it help? What is S3 Glacier?
   What is the difference between DynamoDB PAY_PER_REQUEST vs PROVISIONED?

5. DatabaseStack — create:
   - RDS PostgreSQL 15, db.t3.micro, Single-AZ (cheapest for learning)
   - 20GB gp2 storage (NOT gp3 — gp2 is covered by free tier if eligible)
   - Store credentials in AWS Secrets Manager (never hardcode passwords)
   - Enable deletion_protection=False (so we can tear down easily)
   - Set instance_identifier to 'ecommerce-db'
   Explain: what is Secrets Manager and why use it over environment variables?
   What is the difference between Single-AZ and Multi-AZ RDS?
   What would Multi-AZ cost and when would you need it?

6. StreamingStack — create:
   - Kinesis Data Stream: ecommerce-orders-stream
   - 1 shard, provisioned mode (cheapest — $0.015/shard-hr)
   - Retention: 24 hours (default, free)
   Explain: what is a shard? What is the difference between Kinesis
   Data Streams and Kinesis Firehose — when would you use each?
   How does Kinesis compare to Apache Kafka? To SQS?

7. After writing all stacks, show me how to:
   cdk diff      (preview changes before deploying)
   cdk synth     (generate CloudFormation template — show me what it looks like)
   cdk deploy --all  (deploy everything)
   cdk destroy --all (tear everything down)
   
   Explain: what is CloudFormation? What is the relationship between CDK
   and CloudFormation? What is a stack rollback?

8. Add a cdk.json tag: {"project": "ecommerce-pipeline"} to all resources.
   Explain: what are resource tags, and why do data engineers use them for
   cost tracking and governance?
```

**Learning checkpoint — understand these before moving on:**
- Run `cdk synth` and open the generated CloudFormation JSON. Find the RDS resource. Find the Kinesis stream. Understand what CDK generated.
- What is the difference between imperative code (Python CDK) and declarative IaC (raw CloudFormation YAML)?
- Why does the RDS security group only allow port 5432 from the Lambda security group, not from 0.0.0.0/0?
- In the real world, what is the risk of storing DB credentials as plaintext in environment variables?

**Broader concepts to explore:**
- How does CDK compare to Terraform? What are the tradeoffs?
- What is a CloudFormation stack drift? How do you detect it?
- What is AWS Organizations and how do large companies manage multi-account AWS setups?

---

## SECTION 2 — IAM: Identity and Access Management (Cloud DCL)

```
IAM is AWS's permission system — the cloud equivalent of SQL's DCL
(GRANT, REVOKE, CREATE ROLE). This section teaches it deeply.

1. Create the following IAM roles in ComputeStack (explain each):

   LambdaGeneratorRole:
     Trust policy: allows Lambda service to assume this role
     Permissions:
       - kinesis:PutRecord, kinesis:PutRecords on the orders stream only
       - secretsmanager:GetSecretValue on the DB secret only
       - logs:CreateLogGroup, logs:CreateLogStream, logs:PutLogEvents (CloudWatch)
     Explain: what is a trust policy? What is the principle of least privilege?
     Why does this role NOT have s3:* permission?

   LambdaProcessorRole:
     Trust policy: allows Lambda
     Permissions:
       - kinesis:GetRecords, kinesis:GetShardIterator, kinesis:DescribeStream,
         kinesis:ListShards (to consume the stream)
       - s3:PutObject on the raw bucket only
       - dynamodb:PutItem, dynamodb:UpdateItem on the live_kpis table only
       - secretsmanager:GetSecretValue on the DB secret
       - rds-data:ExecuteStatement (if using RDS Data API)
       - logs:* (CloudWatch)

   GlueJobRole:
     Trust policy: allows Glue service
     Permissions:
       - s3:GetObject on raw bucket, s3:PutObject on processed bucket
       - s3:GetObject on glue-scripts bucket
       - glue:* (Glue catalog operations)
       - logs:*
   
   ApiLambdaRole:
     Trust policy: allows Lambda
     Permissions:
       - lambda:InvokeFunction on the generator Lambda only
       - logs:*

2. Write an IAM policy document as JSON (not CDK — raw JSON) that grants
   read-only access to the Athena query results bucket and the processed
   bucket. Explain each field: Version, Statement, Effect, Action,
   Resource, Principal, Condition.

3. Explain these IAM concepts clearly:
   - Role vs User vs Group — when do you use each?
   - Inline policy vs managed policy vs customer managed policy
   - Resource-based policy vs identity-based policy (with S3 bucket policy example)
   - The ARN format: arn:aws:service:region:account-id:resource
   - What is STS (Security Token Service) and how does AssumeRole work?
   - What is an IAM permission boundary?

4. Show how to audit permissions:
   - aws iam simulate-principal-policy (test a permission before deploying)
   - AWS IAM Access Analyzer (detect overly permissive policies)
   - How to list all policies attached to a role: aws iam list-attached-role-policies

5. Create a read-only analyst IAM user with:
   - Programmatic access only (no console)
   - Permission to run Athena queries and read from the processed S3 bucket
   - An IAM condition: StringEquals aws:RequestedRegion us-east-1 
     (restricts access to one region)
   Explain: what are IAM condition keys and when are they used in production?
```

**Learning checkpoint — understand these before moving on:**
- Try to call s3:DeleteObject with LambdaGeneratorRole using the AWS CLI. Observe the AccessDenied error. Understand why.
- Draw on paper the trust relationship: who trusts whom for each role, and what permissions flow from that trust.

**Broader concepts:**
- What is AWS SSO (IAM Identity Center) and how do companies manage developer access at scale?
- What is a Service Control Policy (SCP) in AWS Organizations?
- How does IAM differ from database DCL (GRANT/REVOKE)? What can IAM do that SQL DCL cannot?

---

## SECTION 3 — DDL and DML on RDS PostgreSQL

```
Deploy the database schema and loading logic. This section covers DDL,
DML, and TCL in the context of a cloud-deployed database.

1. Create scripts/db/ddl/01_schemas.sql through 06_indexes.sql using the
   same DDL from the local project, but now adapted for cloud deployment:
   - Use IF NOT EXISTS everywhere (idempotent — safe to re-run on deploy)
   - Add a schema_version table that records which migrations have run
   - Schema: raw, staging, analytics (same medallion architecture)
   
   New cloud-specific table: streaming_audit
     event_id        UUID PRIMARY KEY,
     kinesis_seq_no  VARCHAR(255),   -- Kinesis sequence number
     shard_id        VARCHAR(50),
     arrival_time    TIMESTAMP,
     processed_time  TIMESTAMP,
     status          VARCHAR(20) CHECK (status IN ('received','processed','failed')),
     error_message   TEXT
   Explain: why do we log Kinesis sequence numbers? What is at-least-once
   delivery and how does idempotent processing protect against it?

2. Create scripts/db/migrations/ with a Python migration runner:
   migrations/
     001_initial_schema.sql
     002_add_streaming_audit.sql
     003_add_indexes.sql
   
   The runner (scripts/db/migrate.py):
   - Connects via Secrets Manager (not hardcoded password)
   - Checks schema_version table for already-applied migrations
   - Applies pending migrations in order inside a transaction
   - Records each applied migration in schema_version
   Explain: what is a database migration? What tools do companies use
   in production (Flyway, Liquibase, Alembic)? What is a migration conflict?

3. Create scripts/db/dml/ with the same upsert patterns as the local project.
   Add one new pattern — idempotent event processing:
   
   INSERT INTO staging.orders (order_id, ...)
   SELECT $1, $2, ...
   WHERE NOT EXISTS (
     SELECT 1 FROM staging.orders WHERE order_id = $1
   );
   
   AND the ON CONFLICT version:
   INSERT INTO staging.orders (...) VALUES (...)
   ON CONFLICT (order_id) DO NOTHING;
   
   Explain: what is the difference between these two approaches?
   Which is safer under high concurrency? What is a race condition?

4. Connect Lambda to RDS using psycopg2 inside a Lambda Layer:
   - Create a Lambda Layer for psycopg2 (explain: what is a Lambda Layer?)
   - Use a connection pool (psycopg2 + pg8000 alternatives — explain the tradeoff)
   - Retrieve credentials from Secrets Manager at Lambda cold start
   - Reuse the connection across warm invocations (explain: Lambda warm vs cold start)
   
   Write the connection code with retry logic:
   def get_db_connection():
       # Get secret from Secrets Manager (cached after first call)
       # Connect with SSL (explain: why SSL even inside a VPC?)
       # Set statement_timeout = 30s (explain: what happens without a timeout?)
       # Return connection
   
5. Write TCL-correct Lambda handler for staging upserts:
   def handler(event, context):
       conn = get_db_connection()
       conn.autocommit = False
       try:
           with conn.cursor() as cur:
               cur.execute("SAVEPOINT before_upsert")
               upsert_order(cur, event)
               update_audit(cur, event['kinesis_seq_no'], 'processed')
           conn.commit()
       except psycopg2.IntegrityError:
           conn.execute("ROLLBACK TO before_upsert")
           update_audit(cur, event['kinesis_seq_no'], 'failed', str(e))
           conn.commit()
       except Exception as e:
           conn.rollback()
           raise  # re-raise so Lambda marks invocation as failed
```

**Learning checkpoint:**
- Why does psycopg2 need to be bundled as a Lambda Layer rather than just pip installed?
- What is a Lambda cold start? Run your Lambda 5 times quickly (warm) then wait 15 minutes and run again. Compare the duration in CloudWatch logs.
- What is the difference between `conn.autocommit = False` and the default behavior?

**Broader concepts:**
- What is connection pooling and why does it matter for serverless architectures? (research: PgBouncer, RDS Proxy)
- What is the N+1 query problem? How does it appear in Lambda-to-RDS architectures?
- What is AWS Aurora Serverless and when would it replace RDS in this architecture?

---

## SECTION 4 — Kinesis Data Streams: Real-time Streaming

```
Implement the full streaming layer. This is the core of the project.

1. Create Lambda function: order_generator (triggered by API Gateway)
   File: lambdas/generator/handler.py
   
   The generator:
   - Accepts a POST request with JSON body: {"num_orders": 50, "speed_ms": 200}
   - Uses Faker to generate realistic order events (same schema as local project)
   - Adds intentional dirty data (5% NULL emails, 2% negative prices)
   - Sends each event to Kinesis using boto3 kinesis.put_records()
   - Uses order_id as the partition_key (explain: what is a partition key
     in Kinesis? How does it affect ordering guarantees?)
   - Batches up to 500 records per put_records call (explain: why batch?)
   - Returns {"status": "ok", "events_sent": N, "stream_arn": "..."}
   
   Event schema (JSON):
   {
     "event_type": "order_placed",
     "event_id": "<uuid>",
     "order_id": "<uuid>",
     "customer_id": 123,
     "product_id": 45,
     "order_date": "2024-03-15",
     "quantity": 3,
     "unit_price": 29.99,
     "status": "pending",
     "timestamp": "2024-03-15T14:23:01.123Z",
     "source": "demo_generator"
   }
   
   Explain:
   - What is a Kinesis partition key and how does it map to shards?
   - What is the put_records API? What is ProvisionedThroughputExceededException?
   - What is the Kinesis Producer Library (KPL) and when would you use it?
   - What does "at-least-once delivery" mean? Can the same record appear twice?

2. Create Lambda function: stream_processor (triggered by Kinesis)
   File: lambdas/processor/handler.py
   
   The Event Source Mapping (in CDK):
     - Batch size: 10 records
     - Bisect on error: True (explain: what does bisect on error do?)
     - Maximum retry attempts: 2
     - Starting position: LATEST
   
   The processor:
   - Receives batches of Kinesis records
   - Decodes base64 payload (explain: why is Kinesis data base64 encoded?)
   - Parses JSON event
   - For each record:
     a. Write raw JSON to S3: s3://ecommerce-raw/{date}/{event_id}.json
     b. Upsert into RDS staging.orders (with TCL)
     c. Update DynamoDB live_kpis table with latest counts
     d. Write to streaming_audit table with Kinesis sequence number
   - Handle partial batch failures: return {"batchItemFailures": [...]}
     (explain: what is a partial batch failure response? Why is it important?)
   
   Explain:
   - What is an Event Source Mapping in Lambda?
   - What happens to a failed record? What is a dead-letter queue (DLQ)?
   - What is enhanced fan-out vs shared throughput on Kinesis?
   - Why do we write to both S3 AND RDS? What is the Lambda Fan-out pattern?

3. Create scripts/kinesis_concepts.py (educational — not deployed):
   Show and explain these Kinesis concepts with working boto3 code:
   - GetShardIterator (TRIM_HORIZON, LATEST, AT_SEQUENCE_NUMBER, AT_TIMESTAMP)
   - GetRecords manually (without Lambda trigger)
   - DescribeStream (show shard map)
   - MergeShards and SplitShard (explain: what is resharding?)
   - EnhancedMonitoring (shard-level metrics)
   
   Explain the difference between:
   - Kinesis Data Streams (this project) vs Kinesis Firehose vs Kinesis Analytics
   - Kinesis vs SQS: ordering, replay, consumer groups, cost
   - Kinesis vs Apache Kafka (MSK): managed vs self-managed, cost at scale

4. Add a DLQ (SQS queue) for failed Kinesis records:
   - Create SQS queue: ecommerce-dlq
   - Attach to the stream_processor Lambda
   - Write a separate Lambda that reads from the DLQ, logs the failure,
     and sends a CloudWatch metric: failed_record_count
   Explain: what is a dead-letter queue? What is the difference between
   SQS Standard and SQS FIFO queues?
```

**Learning checkpoint:**
- Trigger the generator with 100 events. Open CloudWatch logs for stream_processor. Verify events appear within 2-3 seconds.
- Deliberately send a malformed record (empty JSON {}). Verify it appears in the DLQ.
- Open the Kinesis console. Find the shard metrics. What is IncomingRecords? What is GetRecords.IteratorAgeMilliseconds?

**Broader concepts:**
- What is backpressure in streaming systems? How does Kinesis handle a slow consumer?
- What is exactly-once semantics? Does Kinesis support it? What would you need to add?
- What is Apache Flink and how does AWS Managed Flink (formerly Kinesis Data Analytics) use it?
- What is a Lambda? What is the event loop model and why does it matter for streaming latency?

---

## SECTION 5 — S3 Data Lake and AWS Glue ETL

```
Build the batch ETL layer: Glue reads from S3 raw, transforms to Parquet,
writes to S3 processed. Athena queries the processed layer.

1. S3 data lake structure (create with CDK + explain):
   s3://ecommerce-raw/
     year=2024/month=03/day=15/hour=14/
       {event_id}.json     ← written by stream_processor Lambda
   
   s3://ecommerce-processed/
     orders/
       year=2024/month=03/day=15/
         part-00000.snappy.parquet
   
   Explain:
   - What is Hive-style partitioning (year=/month=/day=/) and why does
     Athena and Glue use it?
   - What is Parquet format? Why is it better than CSV or JSON for analytics?
   - What is Snappy compression? What compression formats does Parquet support?
   - What is a data lake vs a data warehouse vs a lakehouse?

2. AWS Glue Data Catalog:
   - Create a Glue database: ecommerce_catalog
   - Create a Glue Crawler that scans s3://ecommerce-raw/ and infers schema
   - Schedule the crawler to run every hour
   - Show the resulting Glue table definition (schema, partitions, format)
   
   Explain:
   - What is the Glue Data Catalog? What other services use it?
   - What is a Glue Crawler? What is schema inference?
   - What is the difference between a Glue table and an RDS table?
   - What is Apache Hive Metastore and how does Glue implement it?

3. AWS Glue ETL Job (glue_jobs/raw_to_processed.py):
   Write a PySpark Glue job that:
   
   a. Reads from the Glue catalog (not S3 directly — explain why):
      orders_df = glueContext.create_dynamic_frame.from_catalog(
          database="ecommerce_catalog",
          table_name="raw_orders",
          push_down_predicate="year='2024' and month='03' and day='15'"
      )
   
   b. Converts DynamicFrame to Spark DataFrame (explain the difference)
   
   c. Applies transformations:
      - Cast types (all TEXT in raw → proper types in processed)
      - Drop NULL order_ids
      - Filter negative unit_prices (log them to a quarantine S3 path)
      - Add derived columns: total_price = quantity * unit_price
      - Add processing metadata: _processed_at, _glue_job_run_id
   
   d. Applies data quality rules using AWS Glue Data Quality (DQDL):
      Rules = [
        IsComplete "order_id",
        IsUnique "order_id",
        ColumnValues "unit_price" >= 0,
        RowCount > 10
      ]
      Explain: what is DQDL? How does Glue Data Quality differ from writing
      your own checks?
   
   e. Writes as Parquet with Snappy compression, partitioned by date:
      glueContext.write_dynamic_frame.from_options(
          frame=output_dyf,
          connection_type="s3",
          connection_options={"path": "s3://ecommerce-processed/orders/",
                              "partitionKeys": ["year", "month", "day"]},
          format="glueparquet",
          format_options={"compression": "snappy"}
      )
   
   f. Updates the Glue catalog with new partition metadata
   
   Explain in depth:
   - What is Apache Spark? What is a DataFrame vs RDD vs DynamicFrame?
   - What is a DPU (Data Processing Unit) in Glue? How is Glue billed?
   - What is lazy evaluation in Spark? What triggers an action?
   - What is a Glue job bookmark and why is it critical for incremental loads?
   - What is the difference between Glue ETL, Glue Studio, and Glue DataBrew?

4. Set up Athena to query the processed layer:
   - Create a workgroup: ecommerce_analysts
   - Set query result location: s3://ecommerce-processed/athena-results/
   - Set data usage limit: 1GB per query (cost control)
   
   Write and explain these Athena queries:
   
   Query 1 — partition pruning (explain EXPLAIN in Athena):
   SELECT order_date, COUNT(*), SUM(total_price)
   FROM processed_orders
   WHERE year='2024' AND month='03'    -- partition pruning!
   GROUP BY order_date
   ORDER BY order_date;
   
   Query 2 — window function over S3 data:
   SELECT order_id, customer_id, total_price,
     SUM(total_price) OVER (
       PARTITION BY customer_id ORDER BY order_date
       ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
     ) AS running_total
   FROM processed_orders
   WHERE year='2024';
   
   Query 3 — CTAS (Create Table As Select — materialise a view to S3):
   CREATE TABLE daily_revenue
   WITH (format='PARQUET', external_location='s3://ecommerce-processed/daily_revenue/')
   AS SELECT order_date, SUM(total_price) AS revenue
      FROM processed_orders GROUP BY order_date;
   
   Explain:
   - How does Athena price queries? ($5/TB scanned — why does Parquet save money?)
   - What is partition pruning in Athena and how does it reduce cost?
   - What is a CTAS query and when do you use it?
   - How does Athena compare to Redshift? To BigQuery? To Snowflake?

5. Wire the Glue job to run after new data appears:
   - EventBridge rule: trigger Glue job when new objects land in s3://ecommerce-raw/
   - Alternatively: schedule with cron(0 * * * ? *) for hourly batch
   Explain: what is EventBridge? What is the difference between event-driven
   and schedule-driven pipelines? Which is better for this use case?
```

**Learning checkpoint:**
- Run the Glue crawler after sending 100 events. Find the inferred schema in the Glue catalog. Compare it to your RDS DDL — what differences do you notice?
- Run the raw_to_processed Glue job. Find the output Parquet in S3. Use the Athena console to query it.
- Compare the data scanned by an Athena query against the raw JSON files vs the processed Parquet. Calculate the cost difference.

**Broader concepts:**
- What is Apache Iceberg and how does it add ACID transactions to S3-based tables? (research: Glue + Iceberg)
- What is a data mesh and how does it change who owns the Glue catalog?
- What is dbt and how would it replace the Glue ETL job in this architecture?
- What is columnar storage and why does it make aggregation queries faster?

---

## SECTION 6 — The Demo Button: API Gateway + React Dashboard

```
Build the demo-able frontend. A user clicks a button, data flows through
the pipeline, and they see results update in real time.

1. Create Lambda function: trigger_demo (triggered by API Gateway)
   File: lambdas/trigger/handler.py
   
   POST /demo/trigger accepts:
   {
     "num_orders": 50,       // 10–500
     "speed_ms": 100,        // delay between events (0–2000ms)
     "include_dirty": true   // add intentional bad data
   }
   
   The handler:
   - Validates input (raise 400 if num_orders > 500)
   - Invokes the order_generator Lambda asynchronously
     (InvocationType='Event' — explain: sync vs async Lambda invocation)
   - Returns immediately: {"demo_id": "<uuid>", "status": "running",
     "estimated_completion_seconds": 15}
   Explain: why return immediately instead of waiting? What is the
   Lambda 29-second API Gateway timeout limit?

2. Create Lambda function: demo_status (GET /demo/status/{demo_id})
   - Reads from DynamoDB live_kpis table
   - Returns current counts: orders processed, revenue total, errors
   Explain: why DynamoDB for live KPIs and not RDS? (hint: connection limits,
   latency, no VPC needed for DynamoDB public endpoint)

3. API Gateway setup (CDK):
   - REST API (not HTTP API — explain the difference)
   - Resources: /demo/trigger (POST), /demo/status/{id} (GET), /metrics (GET)
   - Enable CORS for the dashboard origin
   - Add API key + usage plan (explain: what is throttling? Rate limit: 10 req/sec)
   - Add request validation (body schema for trigger endpoint)
   Explain: what is CORS? Why does API Gateway need it for a browser client?
   What is the difference between REST API and HTTP API in API Gateway?

4. Create the React dashboard (frontend/):
   File: frontend/src/App.jsx
   
   Components:
   - TriggerPanel: form with sliders for num_orders, speed_ms, dirty toggle
     and a large "▶ TRIGGER PIPELINE" button
   - PipelineProgress: animated pipeline diagram showing:
       [API Gateway] → [Lambda] → [Kinesis] → [S3] → [RDS] → [Glue] → [Athena]
       Each node lights up green as events flow through it
   - LiveKPIs: polls /demo/status every 2 seconds and shows:
       • Orders received: 0 → 50 (counting up live)
       • Revenue processed: $0 → $X,XXX
       • Events in Kinesis: X
       • Records in RDS: X
       • Data quality failures: X
   - ResultsTable: after Glue job completes (~2 min), shows Athena query results
   - CostMeter: shows estimated cost of this demo run ($0.00X)
   
   Use React, no complex framework. Tailwind for styling. Deployed to S3.

5. Deploy frontend to S3 + CloudFront (CDK):
   - Build React app: npm run build
   - Upload to ecommerce-dashboard bucket
   - CloudFront distribution pointing to the S3 bucket
   - OAC (Origin Access Control) so S3 is not public (explain: OAC vs OAI)
   - CloudFront cache behavior: no-cache for /api/*, cache 1hr for /static/*
   Explain: what is a CDN? What is CloudFront's edge network? What is cache
   invalidation and when do you need it after a deploy?

6. Wire live updates using polling (simple) and optionally WebSockets (advanced):
   Simple: React polls GET /demo/status every 2 seconds
   Advanced: use API Gateway WebSocket API + Lambda to push updates
   Explain: what is long polling? What is WebSocket? What is Server-Sent Events?
   For a real product with 1000 concurrent users, which approach scales better?
```

**Learning checkpoint:**
- Open your CloudFront URL. Click the trigger button. Watch the KPI counters increment in real time.
- Open CloudWatch. Find the Lambda invocations metric. Find the Kinesis IncomingRecords metric. Watch them spike.
- Open the API Gateway console. Find the latency metrics. What is P50 latency? What is P99?

**Broader concepts:**
- What is a CDN cache hit ratio and why does it matter for cost and performance?
- What is GraphQL and how does it differ from REST for a dashboard like this?
- What is WebSocket vs HTTP polling for real-time updates? When does each make sense?

---

## SECTION 7 — CloudWatch: Monitoring, Logging, and Alerting

```
A pipeline without monitoring is not production-ready. Build a full
observability stack.

1. CloudWatch Dashboard (CDK): create a dashboard named "EcommercePipeline"
   with these widgets:
   
   Row 1 — Pipeline throughput:
   - Lambda invocations/min (generator + processor)
   - Kinesis IncomingRecords/min
   - S3 objects created/min
   
   Row 2 — Latency and errors:
   - Lambda duration P50/P95/P99
   - Lambda error rate
   - Kinesis GetRecords.IteratorAgeMilliseconds (lag indicator — explain this)
   
   Row 3 — Database health:
   - RDS DatabaseConnections
   - RDS CPUUtilization
   - RDS FreeStorageSpace
   
   Row 4 — Cost:
   - Estimated charges (from AWS Billing namespace)
   - Glue DPU-hours consumed
   - Athena data scanned GB
   
   Explain: what is IteratorAgeMilliseconds? Why is it the single most
   important Kinesis health metric? What does it mean when it's rising?

2. CloudWatch Alarms (CDK):
   - Lambda error rate > 5% for 5 minutes → SNS → email alert
   - Kinesis IteratorAgeMilliseconds > 60000 (1 minute lag) → alarm
   - RDS CPUUtilization > 80% for 10 minutes → alarm
   - EstimatedCharges > $5/day → alarm (CRITICAL: cost control)
   - DLQ messages > 0 → alarm (any failed records)
   
   Explain: what is an SNS topic? What is the difference between an alarm
   in ALARM state vs INSUFFICIENT_DATA? What is a composite alarm?

3. Structured logging with CloudWatch Logs:
   Every Lambda must emit structured JSON logs:
   {
     "level": "INFO",
     "event_type": "record_processed",
     "order_id": "abc123",
     "kinesis_seq_no": "49...",
     "duration_ms": 45,
     "timestamp": "2024-03-15T14:23:01Z"
   }
   
   Create CloudWatch Log Insights queries:
   Query 1 — find all failed records in the last hour:
   fields @timestamp, order_id, error_message
   | filter level = "ERROR"
   | sort @timestamp desc
   | limit 100
   
   Query 2 — compute average processing latency:
   filter event_type = "record_processed"
   | stats avg(duration_ms) as avg_ms, p95(duration_ms) as p95_ms by bin(5m)
   
   Explain: what is structured logging? Why is JSON better than plain text
   for CloudWatch Logs Insights? What is a log group vs log stream?

4. AWS Budget (CDK):
   - Create a budget: $100/month total project spend
   - Alert at 50% ($50) and 90% ($90) via email
   - Show how to use Cost Explorer to break down spend by service and by tag
   Explain: what is the difference between a CloudWatch billing alarm and an
   AWS Budget? Which is more reliable for cost control and why?

5. X-Ray distributed tracing:
   - Enable X-Ray on the API Gateway and Lambda functions
   - Trace a single demo request from API Gateway → trigger Lambda →
     generator Lambda → Kinesis → processor Lambda → RDS
   - Show the X-Ray service map
   Explain: what is distributed tracing? What is a trace vs a span?
   How does X-Ray differ from CloudWatch? When would you use both?
```

**Learning checkpoint:**
- Trigger a demo run. Open the CloudWatch dashboard. Find the spike in Lambda invocations. Find the Kinesis iterator age.
- Deliberately break the stream_processor (add a syntax error). Watch the error rate alarm fire. Fix the bug and watch the alarm recover.
- Open X-Ray. Find the service map for your demo run. Click on the RDS node — how much latency is the database adding?

**Broader concepts:**
- What is the difference between metrics, logs, and traces? (The three pillars of observability)
- What are the four golden signals (latency, traffic, errors, saturation)?
- What is OpenTelemetry and how does it relate to X-Ray?
- What is a SLO (Service Level Objective)? How would you define one for this pipeline?

---

## SECTION 8 — Data Engineering Concepts: Broad & Deep

```
This section is pure learning — no new code. Ask Claude Code to explain
each concept, then implement a small example in the project to prove you
understand it.

For EACH concept below, do three things:
1. Ask Claude Code to explain it with a real-world analogy
2. Ask how it appears in THIS project
3. Ask how it generalises to other architectures

BATCH vs STREAMING:
- What is the difference between batch and streaming processing?
- In this project, which parts are batch and which are streaming?
- What is micro-batching? How does Spark Structured Streaming implement it?
- What is the Lambda architecture (Kappa architecture) — not AWS Lambda,
  the data processing pattern?

IDEMPOTENCY:
- What does idempotent mean mathematically?
- Find every place in this project where idempotency is implemented.
- What would happen if the Kinesis processor ran twice for the same record?
- How does the streaming_audit table with Kinesis sequence numbers protect us?

DATA SERIALISATION:
- What is JSON vs Avro vs Parquet vs ORC? Compare: schema, compression,
  read performance, write performance.
- Why does this project use JSON in Kinesis and Parquet in S3?
- What is schema evolution? How does Avro handle it?
- What is the Glue Schema Registry and when would you add it here?

PARTITIONING (data engineering sense, not DB sense):
- What is Hive partitioning? How does year=/month=/day= work on S3?
- What is over-partitioning and why is it a problem (too many tiny files)?
- What is the small files problem in Spark/Glue? How do you solve it?
- What is z-ordering (Delta Lake) and how does it differ from partitioning?

ORCHESTRATION:
- What is Apache Airflow? How does a DAG work?
- In this project, EventBridge plays the role of Airflow. What can Airflow
  do that EventBridge cannot?
- What is AWS Step Functions? When would you use it instead of Airflow?
- What is dbt and how does it fit into modern data stacks?

DATA QUALITY:
- What are the dimensions of data quality (completeness, accuracy, 
  consistency, timeliness, uniqueness, validity)?
- In this project, where is each dimension checked?
- What is Great Expectations? Soda Core? Monte Carlo?
- What is data observability vs data quality?

DATA GOVERNANCE:
- What is a data catalog? How does the Glue Data Catalog implement one?
- What is data lineage? How would you trace where a DynamoDB KPI came from?
- What is PII (personally identifiable information)? Where is it in this project?
- What is AWS Macie and what does it do with PII in S3?

LAKEHOUSE ARCHITECTURE:
- What is Apache Iceberg? How does it add ACID transactions to S3?
- What is Delta Lake? What is Apache Hudi?
- How do these compare to a traditional data warehouse like Redshift?
- What is the medallion architecture (bronze/silver/gold)? How does raw/
  staging/analytics in this project map to it?

EVENT-DRIVEN ARCHITECTURE:
- What is an event? What is an event schema?
- What is event sourcing? How does it differ from CRUD?
- What is CQRS (Command Query Responsibility Segregation)?
- In this project, how does Kinesis implement an event-driven pattern?

CLOUD DATA WAREHOUSE:
- What is Amazon Redshift? How does it differ from RDS PostgreSQL?
- What is Snowflake? BigQuery? Databricks?
- When would you add Redshift to this architecture instead of Athena?
- What is a columnar database and why is it faster for analytics?
```

---

## SECTION 9 — Deployment, Teardown, and Demo Script

```
Finalize the project for reliable demo execution.

1. Create a Makefile with these targets:
   
   make deploy:
     cdk deploy --all --require-approval never
     python scripts/db/migrate.py
     cd frontend && npm run build && aws s3 sync dist/ s3://ecommerce-dashboard-{id}/
     aws cloudfront create-invalidation --distribution-id {id} --paths "/*"
   
   make demo:
     # Starts the demo (used during presentations)
     echo "Pipeline URL: https://{cloudfront_id}.cloudfront.net"
     echo "Triggering test run..."
     curl -X POST https://{api_id}.execute-api.us-east-1.amazonaws.com/prod/demo/trigger \
       -H "x-api-key: {key}" \
       -d '{"num_orders": 100, "speed_ms": 100}'
   
   make teardown:
     # Stop RDS to save money between sessions
     aws rds stop-db-instance --db-instance-identifier ecommerce-db
     # Delete Kinesis stream (recreate with CDK when needed)
     aws kinesis delete-stream --stream-name ecommerce-orders-stream
   
   make restore:
     aws rds start-db-instance --db-instance-identifier ecommerce-db
     cdk deploy StreamingStack  # recreate Kinesis
   
   Explain: why stop RDS instead of deleting it? What data is preserved
   when you stop an RDS instance? (hint: storage persists, connections drop)

2. Write a DEMO_SCRIPT.md for presenting to an audience:
   
   DEMO SCRIPT: E-commerce Real-time Pipeline (10 minutes)
   
   Opening (1 min):
   "This pipeline processes e-commerce orders in real time. I'll click one
   button and we'll watch data flow from generation through streaming,
   into a database, transformed by Glue, and queryable via Athena —
   all in under 2 minutes."
   
   Step 1 — Show architecture (1 min):
   Open CloudWatch dashboard. Point out current baseline metrics.
   
   Step 2 — Trigger the demo (30 sec):
   Open https://{cloudfront_url}. Set num_orders=200, speed_ms=50.
   Click TRIGGER PIPELINE. Show the button response: "Demo running..."
   
   Step 3 — Watch streaming (2 min):
   - Point to Kinesis IncomingRecords spike
   - Point to Lambda processor invocations
   - Point to Live KPIs counting up in the dashboard
   - Point to RDS connections metric
   
   Step 4 — Show data in RDS (1 min):
   Run in psql: SELECT COUNT(*), SUM(total_price) FROM staging.orders;
   Show the row count matches the dashboard.
   
   Step 5 — Show Glue job (1 min):
   Open Glue console. Show job run in progress or completed.
   Show the Parquet files in S3.
   
   Step 6 — Query with Athena (2 min):
   Run the daily revenue query. Show data scanned (tiny — <1MB).
   Run the window function query. Explain what it shows.
   
   Step 7 — Show monitoring (1 min):
   Open CloudWatch. Show all-green alarms. Find the demo spike.
   Show X-Ray service map for this run.
   
   Closing (30 sec):
   "Total AWS cost for this demo: approximately $0.02.
   All infrastructure is defined as code and can be deployed in 15 minutes."

3. Write a cost teardown checklist:
   After every session, verify these resources are stopped/deleted:
   [ ] RDS instance: STOPPED (not deleted)
   [ ] Kinesis shard: 0 shards if deleted, 1 if kept ($0.36/day)
   [ ] Lambda functions: no cost at rest (only invocations)
   [ ] S3: ~$0.001/day (negligible for small data)
   [ ] DynamoDB: free tier (no cost)
   [ ] CloudFront: free tier (no cost)
   [ ] CloudWatch: free tier for alarms, minimal for logs
   Estimated idle cost after teardown: <$0.05/day
```

---

## SECTION 10 — Capstone: Self-assessment questions

```
Before considering this project complete, answer every question below
without looking at the code or asking Claude. Write your answers in a
ANSWERS.md file. Then ask Claude Code to review your answers.

These questions go BEYOND this project — they test whether you have
built transferable knowledge.

IAM / Security:
1. A colleague's Lambda can't read from S3. They have AmazonS3FullAccess
   attached to their role. Why might it still fail?
2. Explain a scenario where a resource-based policy DENIES access even though
   the IAM role has s3:GetObject permission.
3. What is the difference between authentication and authorisation?

Kinesis / Streaming:
4. Your Kinesis stream has 1 shard and IteratorAgeMilliseconds is growing.
   What does that mean? What are your options?
5. A Kinesis record appears to be processed twice in your database. The
   Lambda ran twice due to a retry. How do you prevent the duplicate?
6. When would you choose SQS over Kinesis? Give a concrete example.

S3 / Glue / Athena:
7. An Athena query scans 500GB even though you only need yesterday's data.
   What is likely wrong and how do you fix it?
8. A Glue job processes the same data twice every time it runs. How do you
   fix this? (hint: job bookmarks)
9. Explain why Parquet queries cost less in Athena than JSON queries for
   the same data.

RDS / SQL:
10. Your Lambda is timing out when inserting into RDS. Concurrent executions
    hit 100 and RDS max_connections is 87. What are your three options?
11. Write a SQL query (without looking it up) that finds customers who placed
    an order in each of the last 3 months using window functions.
12. What is the difference between ROLLBACK and ROLLBACK TO SAVEPOINT?

Architecture:
13. You need to add a feature: email customers 24 hours after their order is
    placed. Which AWS services would you add and why?
14. Your demo runs fine but when 1000 users click the button simultaneously,
    the API Gateway returns 429 errors. What is happening and how do you fix it?
15. Describe the journey of one order event from the demo button click to
    appearing in Athena query results. Name every service it touches.

Cost:
16. Your bill is $200 this month instead of $50. Which AWS service would you
    check first? How would you find the cause in Cost Explorer?
17. Kinesis is $0.015/shard-hour. If you run 1 shard 24/7 for a month, what
    is the cost?
18. How do you reduce Athena costs? Name three specific techniques.
```

---

## Key AWS Service Glossary (learn these as you build)

| Term | What it is | Closest non-AWS equivalent |
|---|---|---|
| IAM Role | Temporary credentials assigned to a service | PostgreSQL role (GRANT) |
| Lambda | Serverless function, runs on demand | A Python script you don't manage |
| Kinesis | Managed event stream | Apache Kafka |
| S3 | Object storage | A file system in the cloud |
| Glue | Managed Spark ETL | Apache Spark + Airflow |
| Athena | Serverless SQL on S3 | DuckDB / Presto on your files |
| DynamoDB | NoSQL key-value store | Redis + MongoDB |
| API Gateway | Managed HTTP router | Nginx + Flask routing |
| CloudWatch | Metrics + logs + alarms | Prometheus + Grafana + PagerDuty |
| CloudFront | Global CDN | Nginx caching layer |
| CDK | IaC in real programming languages | Terraform |
| Secrets Manager | Encrypted secret store | HashiCorp Vault |
| EventBridge | Event bus / cron scheduler | Airflow scheduler |
| SQS | Managed message queue | RabbitMQ |
| X-Ray | Distributed tracing | Jaeger / Zipkin |

---

## How to get the most from Claude Code

**When you hit an error:** Paste the FULL error message, the file path,
and the last 20 lines of code before the error. Say "explain what this
error means and why it happened" before asking for a fix.

**When something works:** Ask "now explain what would break this in production
at 100x the current data volume."

**When you learn a new service:** Ask "compare this service to the open-source
alternative I would use if I weren't on AWS."

**For every IAM error:** Ask "what exact permission is missing and WHY was
it missing — what is the trust chain?"

**For every cost question:** Ask "show me how to verify this in the AWS
Cost Explorer console before I assume anything."