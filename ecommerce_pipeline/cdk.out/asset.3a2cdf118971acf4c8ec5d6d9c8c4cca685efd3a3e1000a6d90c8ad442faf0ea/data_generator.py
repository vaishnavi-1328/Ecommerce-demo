"""
Data Generator Lambda — Full Implementation
=============================================

WHAT THIS FUNCTION DOES IN THE PIPELINE:
    API Gateway POST /generate
          ↓
    data_generator.handler()
          ↓
    kinesis.put_records()  (batch write, up to 500 records per call)
          ↓
    ecommerce-orders-stream (Kinesis shard)
          ↓
    [stream_processor.py picks up from here]

WHY GENERATE FAKE DATA INSTEAD OF USING REAL DATA?
    For a portfolio project you control the schema end-to-end.
    Faker gives statistically plausible data (realistic names, addresses,
    prices) without any privacy/GDPR risk. In a real pipeline you would
    replace this Lambda with a Kinesis producer SDK in your application
    (e.g., your checkout service calling put_records after each order).

THE BOTO3 CLIENT PLACEMENT PATTERN (critical for Lambda performance):
    Bad:  def handler(event, context):
              client = boto3.client("kinesis")  ← created on EVERY invocation
              ...

    Good: client = boto3.client("kinesis")      ← created ONCE at module load
          def handler(event, context):          ← reused on warm invocations
              ...

    Why it matters:
    - Module-level code runs once per execution environment initialisation
    - boto3 client creation involves DNS lookup + TLS handshake (~30-100ms)
    - Lambda keeps environments warm for ~5-15 min; reusing the client saves
      that latency on every subsequent call in the same environment
    - For a function invoked every 10s, this saves ~80ms × many calls/day

KINESIS PUT_RECORDS vs PUT_RECORD:
    put_record:  1 API call per record. Simple, low latency per record.
                 Cost: 25 PUT units per second = 1MB/s max per shard.
                 Use when: single high-priority record needs immediate delivery.

    put_records: up to 500 records OR 5MB per API call (whichever hits first).
                 More efficient. Each record still gets its own sequence number.
                 Returns FailedRecordCount — individual records can fail without
                 failing the whole batch (unlike SQS which is all-or-nothing).
                 Use when: generating multiple events in one Lambda invocation.

    IMPORTANT — put_records failure semantics:
        HTTP 200 response does NOT mean all records succeeded.
        You MUST check response["FailedRecordCount"] > 0 and check each
        record's ErrorCode field to find and retry the failed ones.
        We implement this retry loop below.
"""

import json
import os
import random
import time
import uuid
from datetime import datetime, timezone
from typing import Any

import boto3
from faker import Faker

# ── Module-level (warm-reuse optimisation) ────────────────────────────────────
kinesis_client = boto3.client("kinesis")
fake = Faker()
STREAM_NAME = os.environ["STREAM_NAME"]

# Product catalogue — fixed set so we get meaningful aggregation in analytics
PRODUCTS = [
    {"product_id": i, "name": name, "category": cat, "base_price": price}
    for i, (name, cat, price) in enumerate([
        ("Wireless Headphones",    "electronics",  89.99),
        ("Running Shoes",          "apparel",       74.99),
        ("Coffee Maker",           "home",         129.99),
        ("Python Cookbook",        "books",         39.99),
        ("Yoga Mat",               "fitness",       34.99),
        ("Mechanical Keyboard",    "electronics",  149.99),
        ("Stainless Water Bottle", "home",          24.99),
        ("Noise Cancelling Buds",  "electronics",  199.99),
        ("Denim Jacket",           "apparel",       89.99),
        ("Blender Pro",            "home",          79.99),
    ], start=1)
]
PRODUCT_MAP = {p["product_id"]: p for p in PRODUCTS}
STATUSES = ["pending", "confirmed", "processing", "shipped", "delivered", "cancelled"]
STATUS_WEIGHTS = [0.15, 0.20, 0.15, 0.25, 0.20, 0.05]  # realistic distribution


def _make_order(customer_id: int | None = None) -> dict:
    """
    Generate one realistic e-commerce order event.

    This schema is the contract between producer (this function) and
    all downstream consumers (stream_processor, Glue ETL, Athena queries).
    Any schema change here breaks downstream — in production you'd use
    a Schema Registry (AWS Glue Schema Registry or Confluent) to enforce
    and version this contract.
    """
    product = random.choice(PRODUCTS)
    quantity = random.randint(1, 5)
    unit_price = round(product["base_price"] * random.uniform(0.85, 1.15), 2)
    discount = round(random.uniform(0, 0.20), 2) if random.random() < 0.3 else 0.0
    subtotal = round(unit_price * quantity, 2)
    discount_amount = round(subtotal * discount, 2)
    tax_rate = 0.08
    tax_amount = round((subtotal - discount_amount) * tax_rate, 2)
    total = round(subtotal - discount_amount + tax_amount, 2)
    now = datetime.now(timezone.utc)

    return {
        # ── Identifiers ────────────────────────────────────────────────────
        "order_id":        str(uuid.uuid4()),
        "customer_id":     customer_id or random.randint(1, 1000),

        # ── Product info ───────────────────────────────────────────────────
        "product_id":      product["product_id"],
        "product_name":    product["name"],
        "category":        product["category"],

        # ── Financials ─────────────────────────────────────────────────────
        "quantity":        quantity,
        "unit_price":      unit_price,
        "discount_pct":    discount,
        "discount_amount": discount_amount,
        "tax_amount":      tax_amount,
        "total_amount":    total,

        # ── Status & timestamps ────────────────────────────────────────────
        "status":          random.choices(STATUSES, weights=STATUS_WEIGHTS, k=1)[0],
        "created_at":      now.isoformat(),
        "updated_at":      now.isoformat(),

        # ── Shipping ───────────────────────────────────────────────────────
        "shipping_country": fake.country_code(),
        "shipping_city":    fake.city(),

        # ── Metadata ──────────────────────────────────────────────────────
        # event_type: used by consumers to route events.
        # In a real system you might have order.created, order.updated,
        # order.cancelled — all on the same stream, consumers filter by type.
        "event_type":      "order.created",
        "schema_version":  "1.0",
    }


def _put_records_with_retry(records: list[dict], max_retries: int = 3) -> dict:
    """
    Write records to Kinesis with exponential-backoff retry on partial failures.

    Kinesis put_records can partially succeed: some records land in the shard,
    others fail with ProvisionedThroughputExceededException (throttle) or
    InternalFailure. A HTTP 200 response just means the API call itself
    succeeded — not that all records were accepted.

    This function retries only the failed records, using exponential backoff:
        attempt 1: immediately
        attempt 2: wait 1s
        attempt 3: wait 2s
        (2^n seconds — standard pattern for rate-limit errors)

    Real-world note: in high-throughput pipelines, failures here mean you
    need more shards. Each shard handles 1MB/s or 1000 records/s writes.
    Monitor the WriteProvisionedThroughputExceeded CloudWatch metric.
    """
    pending = records
    total_failed = 0

    for attempt in range(max_retries):
        response = kinesis_client.put_records(
            StreamName=STREAM_NAME,
            Records=pending,
        )

        failed_count = response.get("FailedRecordCount", 0)
        if failed_count == 0:
            break

        # Extract only the failed records to retry
        failed_records = []
        for i, result in enumerate(response["Records"]):
            if "ErrorCode" in result:
                failed_records.append(pending[i])

        total_failed = len(failed_records)
        print(
            f"Attempt {attempt + 1}: {failed_count} records failed "
            f"(e.g. {response['Records'][0].get('ErrorCode', 'unknown')}). "
            f"Retrying {total_failed} records..."
        )

        pending = failed_records
        if attempt < max_retries - 1:
            time.sleep(2 ** attempt)  # exponential backoff: 1s, 2s, 4s

    return {
        "attempted": len(records),
        "final_failed": len(pending) if response.get("FailedRecordCount", 0) > 0 else 0,
    }


def handler(event: dict, context: Any) -> dict:
    """
    Lambda handler — entry point called by AWS on each invocation.

    Trigger sources and their event shapes:
        API Gateway HTTP API (v2):
            event["requestContext"]["http"]["method"] == "POST"
            event["body"] = '{"count": 50}'   (JSON string, not dict)
            event["queryStringParameters"] = {"count": "50"}

        EventBridge schedule (Section 3 — recurring batch generation):
            event = {"source": "aws.events", "detail": {"count": 20}}

        Manual test (aws lambda invoke):
            event = {"count": 100}

    We handle all three shapes with fallback defaults.
    """
    # ── Parse count from any trigger shape ────────────────────────────────
    count = 20  # default

    if "body" in event and event["body"]:
        try:
            body = json.loads(event["body"]) if isinstance(event["body"], str) else event["body"]
            count = int(body.get("count", count))
        except (json.JSONDecodeError, ValueError):
            pass
    elif "queryStringParameters" in event and event["queryStringParameters"]:
        try:
            count = int(event["queryStringParameters"].get("count", count))
        except (TypeError, ValueError):
            pass
    elif "count" in event:
        count = int(event["count"])
    elif "detail" in event and "count" in event.get("detail", {}):
        count = int(event["detail"]["count"])

    count = max(1, min(count, 500))  # clamp: 1–500 (Kinesis put_records limit)

    # ── Build records ──────────────────────────────────────────────────────
    # Kinesis put_records format: list of {"Data": bytes, "PartitionKey": str}
    #
    # PartitionKey determines which shard receives the record (via MD5 hash).
    # Using order_id (UUID) as partition key = uniform distribution across shards.
    # If we used customer_id, one shard gets all orders for customers 1-333,
    # another gets 334-666, etc. — less uniform, but preserves order history
    # within one shard. Trade-off depends on your consumer's needs.
    kinesis_records = []
    generated_orders = []
    for _ in range(count):
        order = _make_order()
        generated_orders.append(order)
        kinesis_records.append({
            "Data": json.dumps(order).encode("utf-8"),
            "PartitionKey": order["order_id"],
        })

    # ── Write to Kinesis ───────────────────────────────────────────────────
    result = _put_records_with_retry(kinesis_records)

    print(
        f"Generated {count} orders | "
        f"Kinesis: {result['attempted'] - result['final_failed']} succeeded, "
        f"{result['final_failed']} failed | "
        f"Stream: {STREAM_NAME}"
    )

    # ── Return HTTP-compatible response ───────────────────────────────────
    # API Gateway passes this directly to the caller.
    # Even for EventBridge triggers, returning a dict is fine (ignored by EventBridge).
    return {
        "statusCode": 200,
        "headers": {
            "Content-Type": "application/json",
            "Access-Control-Allow-Origin": "*",
        },
        "body": json.dumps({
            "message": f"Generated {count} orders",
            "stream": STREAM_NAME,
            "kinesis_success": result["attempted"] - result["final_failed"],
            "kinesis_failed": result["final_failed"],
            "sample_order": generated_orders[0] if generated_orders else None,
        }),
    }
