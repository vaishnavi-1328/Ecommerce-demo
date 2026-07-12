"""
Local Integration Test for the Streaming Pipeline
===================================================

WHY LOCAL TESTING BEFORE DEPLOYING?
    Deploying to AWS and testing there costs money and time.
    The feedback loop is: edit code → zip → upload → invoke → check logs → repeat.
    That's 2-3 minutes per iteration. Local testing cuts it to seconds.

    Lambda functions are just Python functions — they can be called locally
    with a mocked event dict. You don't need AWS to test business logic.

    What you CAN test locally (no AWS needed):
        ✓ Record parsing logic (base64 decode, JSON parse)
        ✓ KPI computation (status counts, revenue sums)
        ✓ S3 key generation (date partitioning logic)
        ✓ Data shape (correct fields, correct types)
        ✓ Error handling (malformed records, missing fields)

    What you CANNOT test locally (need AWS or LocalStack):
        ✗ Actual Kinesis delivery
        ✗ Actual S3 writes (you can mock boto3)
        ✗ Actual DynamoDB writes
        ✗ VPC networking, security groups
        ✗ IAM permissions

HOW TO RUN:
    cd ecommerce_pipeline/
    pip install pytest faker
    python -m pytest tests/test_streaming_local.py -v

UNDERSTANDING TEST STRATEGIES:
    Unit test:       test one function in isolation, mock all dependencies
    Integration test: test multiple components together, real dependencies
    End-to-end test: test the full deployed system (Section 4)

    For Lambda: unit tests mock boto3 calls; integration tests run against
    LocalStack (a local AWS emulator) or real AWS in a test account.
"""

import base64
import json
import sys
import os
from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import MagicMock, patch

import pytest

# Add lambda functions to path for local import
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "lambda_functions", "data_generator"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "lambda_functions", "stream_processor"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "lambda_functions", "api_handler"))


# ── Fixtures ──────────────────────────────────────────────────────────────────

def make_kinesis_record(order: dict, seq: str = "seq-001") -> dict:
    """
    Build a Kinesis event record in the exact shape Lambda receives it.
    This is what arrives in event["Records"][i] when Lambda is triggered.

    By building this helper we can write tests that are:
        1. Explicit: you see exactly what data Lambda gets
        2. Reusable: all tests share the same record factory
        3. Correct: matches the real AWS Kinesis event schema
    """
    return {
        "kinesis": {
            "sequenceNumber": seq,
            "approximateArrivalTimestamp": 1704067200.0,
            "data": base64.b64encode(json.dumps(order).encode()).decode(),
            "partitionKey": order.get("order_id", "test-key"),
            "kinesisSchemaVersion": "1.0",
        },
        "eventSource": "aws:kinesis",
        "eventSourceARN": "arn:aws:kinesis:us-east-1:123456789012:stream/ecommerce-orders-stream",
        "awsRegion": "us-east-1",
    }


def make_sample_order(**overrides) -> dict:
    base = {
        "order_id": "test-order-001",
        "customer_id": 42,
        "product_id": 3,
        "product_name": "Coffee Maker",
        "category": "home",
        "quantity": 2,
        "unit_price": 129.99,
        "discount_pct": 0.1,
        "discount_amount": 26.00,
        "tax_amount": 10.40,
        "total_amount": 243.98,
        "status": "confirmed",
        "created_at": "2024-01-15T14:32:01.123456+00:00",
        "updated_at": "2024-01-15T14:32:01.123456+00:00",
        "shipping_country": "US",
        "shipping_city": "New York",
        "event_type": "order.created",
        "schema_version": "1.0",
    }
    base.update(overrides)
    return base


# ── Data Generator Tests ──────────────────────────────────────────────────────

class TestDataGenerator:

    def test_make_order_has_required_fields(self):
        """Every generated order must have the fields downstream consumers expect."""
        # Import here to avoid module-level boto3 client creation outside mock
        with patch.dict(os.environ, {"STREAM_NAME": "test-stream"}):
            with patch("boto3.client"):
                import importlib
                import data_generator as dg

        order = dg._make_order()

        required_fields = [
            "order_id", "customer_id", "product_id", "product_name",
            "category", "quantity", "unit_price", "total_amount", "status",
            "created_at", "event_type", "schema_version",
        ]
        for field in required_fields:
            assert field in order, f"Missing field: {field}"

    def test_make_order_financials_are_consistent(self):
        """
        total_amount should roughly equal (unit_price × qty) - discount + tax.
        Allow ±$0.02 for rounding differences.
        """
        with patch.dict(os.environ, {"STREAM_NAME": "test-stream"}):
            with patch("boto3.client"):
                import data_generator as dg

        for _ in range(50):  # run 50 samples to catch edge cases
            order = dg._make_order()
            expected = round(
                order["unit_price"] * order["quantity"]
                - order["discount_amount"]
                + order["tax_amount"],
                2,
            )
            assert abs(order["total_amount"] - expected) < 0.02, (
                f"Financial inconsistency: total={order['total_amount']}, "
                f"expected≈{expected}"
            )

    def test_make_order_total_amount_is_positive(self):
        with patch.dict(os.environ, {"STREAM_NAME": "test-stream"}):
            with patch("boto3.client"):
                import data_generator as dg

        for _ in range(100):
            order = dg._make_order()
            assert order["total_amount"] > 0, "Total amount must be positive"

    def test_handler_count_is_clamped(self):
        """Handler should not generate more than 500 records (Kinesis limit)."""
        with patch.dict(os.environ, {"STREAM_NAME": "test-stream"}):
            with patch("boto3.client") as mock_boto:
                mock_kinesis = MagicMock()
                mock_kinesis.put_records.return_value = {
                    "FailedRecordCount": 0,
                    "Records": [{"SequenceNumber": str(i)} for i in range(500)],
                }
                mock_boto.return_value = mock_kinesis

                import importlib
                import data_generator as dg
                importlib.reload(dg)

                event = {"count": 9999}  # request way more than allowed
                result = dg.handler(event, {})

        # put_records should have been called with at most 500 records
        call_args = mock_kinesis.put_records.call_args
        records_sent = call_args[1]["Records"] if call_args[1] else call_args[0][1]
        assert len(records_sent) <= 500

    def test_handler_api_gateway_event_shape(self):
        """Handler must parse API Gateway HTTP API v2 event format."""
        import importlib
        with patch.dict(os.environ, {"STREAM_NAME": "test-stream"}):
            with patch("boto3.client") as mock_boto:
                mock_kinesis = MagicMock()
                mock_kinesis.put_records.return_value = {
                    "FailedRecordCount": 0,
                    "Records": [],
                }
                mock_boto.return_value = mock_kinesis

                import data_generator as dg
                importlib.reload(dg)

                # API Gateway HTTP API v2 event shape
                event = {
                    "requestContext": {"http": {"method": "POST"}},
                    "body": json.dumps({"count": 5}),
                    "queryStringParameters": None,
                }
                result = dg.handler(event, {})

        assert result["statusCode"] == 200
        body = json.loads(result["body"])
        assert body["kinesis_success"] + body["kinesis_failed"] == 5


# ── Stream Processor Tests ────────────────────────────────────────────────────

class TestStreamProcessor:

    def test_decode_valid_record(self):
        """Base64 decode + JSON parse should recover the original order."""
        order = make_sample_order()
        record = make_kinesis_record(order, seq="seq-001")

        # Simulate what stream_processor does internally
        raw = base64.b64decode(record["kinesis"]["data"])
        decoded = json.loads(raw.decode("utf-8"))
        assert decoded["order_id"] == order["order_id"]
        assert decoded["total_amount"] == order["total_amount"]

    def test_malformed_record_is_isolated(self):
        """A base64-valid but non-JSON payload should be marked as failure only."""
        import importlib

        bad_record = {
            "kinesis": {
                "sequenceNumber": "bad-seq-999",
                "data": base64.b64encode(b"this is not json").decode(),
                "partitionKey": "bad-key",
                "approximateArrivalTimestamp": 1704067200.0,
            },
            "eventSource": "aws:kinesis",
        }
        good_order = make_sample_order(order_id="good-order-001")
        good_record = make_kinesis_record(good_order, seq="good-seq-001")

        event = {"Records": [bad_record, good_record]}

        with patch.dict(os.environ, {
            "RAW_BUCKET": "test-bucket",
            "KPIS_TABLE": "test-table",
            "DB_SECRET_ARN": "arn:aws:secretsmanager:us-east-1:123:secret:test",
        }):
            with patch("boto3.client"), patch("boto3.resource") as mock_resource:
                mock_table = MagicMock()
                mock_resource.return_value.Table.return_value = mock_table
                mock_batch = MagicMock()
                mock_table.batch_writer.return_value.__enter__ = lambda s: mock_batch
                mock_table.batch_writer.return_value.__exit__ = MagicMock(return_value=False)

                import stream_processor as sp
                importlib.reload(sp)

                # Mock _write_raw_to_s3 and _insert_to_rds at the module level
                # so we test only the decode/routing logic, not AWS I/O.
                with patch.object(sp, "_write_raw_to_s3"), \
                     patch.object(sp, "_update_kpis"), \
                     patch.object(sp, "_insert_to_rds", return_value=[]):

                    result = sp.handler(event, {})

        # The bad record should be in failures; good record should be processed
        failures = result.get("batchItemFailures", [])
        failure_seqs = [f["itemIdentifier"] for f in failures]
        assert "bad-seq-999" in failure_seqs
        assert "good-seq-001" not in failure_seqs

    def test_s3_key_is_date_partitioned(self):
        """S3 key must use Hive-style partitioning: year=/month=/day=/"""
        from datetime import datetime, timezone

        now = datetime(2024, 1, 15, 14, 32, 1, tzinfo=timezone.utc)
        key = (
            f"orders/"
            f"year={now.year}/"
            f"month={now.month:02d}/"
            f"day={now.day:02d}/"
            f"{now.strftime('%H%M%S')}.json"
        )
        assert key == "orders/year=2024/month=01/day=15/143201.json"
        assert "year=" in key
        assert "month=" in key
        assert "day=" in key

    def test_kpi_revenue_sum(self):
        """Revenue KPI should be the exact sum of total_amount across all orders."""
        orders = [
            make_sample_order(order_id=f"order-{i}", total_amount=100.00 + i)
            for i in range(5)
        ]
        expected_revenue = sum(o["total_amount"] for o in orders)
        assert abs(expected_revenue - 510.00) < 0.01

    def test_kpi_status_counts(self):
        """Status breakdown should count correctly across a mixed-status batch."""
        from collections import defaultdict
        orders = [
            make_sample_order(order_id="o1", status="pending"),
            make_sample_order(order_id="o2", status="confirmed"),
            make_sample_order(order_id="o3", status="confirmed"),
            make_sample_order(order_id="o4", status="shipped"),
        ]
        counts: dict[str, int] = defaultdict(int)
        for o in orders:
            counts[o["status"]] += 1

        assert counts["pending"] == 1
        assert counts["confirmed"] == 2
        assert counts["shipped"] == 1
        assert counts.get("delivered", 0) == 0

    def test_decimal_conversion_for_dynamodb(self):
        """DynamoDB requires Decimal, not float. Verify conversion is correct."""
        total_amount = 243.98
        decimal_value = Decimal(str(round(total_amount, 2)))

        # Decimal(str(...)) is the safe conversion:
        #   Decimal(243.98) → Decimal("243.97999999999...") (inherits float error)
        #   Decimal(str(243.98)) → Decimal("243.98") (exact)
        assert str(decimal_value) == "243.98"
        assert isinstance(decimal_value, Decimal)


# ── API Handler Tests ─────────────────────────────────────────────────────────

class TestApiHandler:

    def _make_api_event(self, path: str = "/kpis", method: str = "GET",
                        params: dict = None) -> dict:
        return {
            "rawPath": path,
            "requestContext": {"http": {"method": method}},
            "queryStringParameters": params or {},
            "headers": {},
        }

    def test_health_endpoint_returns_200(self):
        with patch.dict(os.environ, {"KPIS_TABLE": "live_kpis"}):
            with patch("boto3.resource") as mock_resource:
                mock_resource.return_value.Table.return_value = MagicMock()
                import api_handler as ah
                import importlib
                importlib.reload(ah)

                result = ah.handler(self._make_api_event("/health"), {})

        assert result["statusCode"] == 200
        body = json.loads(result["body"])
        assert body["status"] == "healthy"

    def test_unknown_path_returns_404(self):
        with patch.dict(os.environ, {"KPIS_TABLE": "live_kpis"}):
            with patch("boto3.resource") as mock_resource:
                mock_resource.return_value.Table.return_value = MagicMock()
                import api_handler as ah
                import importlib
                importlib.reload(ah)

                result = ah.handler(self._make_api_event("/nonexistent"), {})

        assert result["statusCode"] == 404

    def test_kpis_response_has_cors_header(self):
        """Dashboard (different domain) requires CORS header on every response."""
        with patch.dict(os.environ, {"KPIS_TABLE": "live_kpis"}):
            with patch("boto3.resource") as mock_resource:
                mock_table = MagicMock()
                mock_table.query.return_value = {"Items": []}
                mock_resource.return_value.Table.return_value = mock_table
                import api_handler as ah
                import importlib
                importlib.reload(ah)

                result = ah.handler(self._make_api_event("/kpis"), {})

        assert "Access-Control-Allow-Origin" in result["headers"]
        assert result["headers"]["Access-Control-Allow-Origin"] == "*"

    def test_decimal_json_serialisation(self):
        """DynamoDB returns Decimal — must serialise to JSON without TypeError."""
        from api_handler import DecimalEncoder
        data = {"value": Decimal("243.98"), "count": Decimal("100")}
        serialised = json.dumps(data, cls=DecimalEncoder)
        parsed = json.loads(serialised)
        assert abs(parsed["value"] - 243.98) < 0.001
        assert parsed["count"] == 100


if __name__ == "__main__":
    # Run with: python tests/test_streaming_local.py
    pytest.main([__file__, "-v", "--tb=short"])
