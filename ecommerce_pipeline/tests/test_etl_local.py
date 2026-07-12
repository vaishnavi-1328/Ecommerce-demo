"""
Local ETL Tests (without Spark/Glue)
======================================
Tests the data quality logic and transformation rules from orders_etl.py
using plain Python + pandas so you can run them locally without Spark installed.

WHY TEST ETL LOGIC WITHOUT SPARK?
    Starting a PySpark session locally takes 15-30 seconds.
    The Glue job's business logic (data quality rules, financial checks,
    partition key generation) doesn't require Spark — it's just Python logic.

    Pattern: extract the logic into pure Python functions → test with pandas.
    The Spark implementation in orders_etl.py wraps the same logic in Spark APIs.
    If the pure Python logic is correct, the Spark logic will be too.

    This mirrors the "pure core, thin shell" architecture principle:
        Pure Python (testable, fast): business logic, validation rules
        Spark/Glue shell (integration test only): I/O, distributed execution

HOW TO RUN:
    pip install pandas pytest
    python -m pytest tests/test_etl_local.py -v
"""

import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pandas as pd
import pytest


# =============================================================================
# PURE PYTHON ETL LOGIC (mirrors orders_etl.py without Spark)
# =============================================================================

VALID_STATUSES = {"pending", "confirmed", "processing", "shipped", "delivered", "cancelled", "refunded"}
VALID_CATEGORIES = {"electronics", "apparel", "home", "books", "fitness"}


def validate_order(order: dict) -> tuple[bool, list[str]]:
    """
    Pure Python implementation of the data quality rules from orders_etl.py.
    Returns (is_valid, list_of_violations).

    WHY RETURN VIOLATIONS INSTEAD OF RAISING?
        Raising on first failure: you only know about one problem.
        Collecting all violations: you see every problem in one pass.
        Production DQ systems (Great Expectations, Deequ) always collect-all.
        Raises are for programming errors; DQ violations are data problems.
    """
    violations = []

    # Rule 1: Required fields
    # Use pd.isna() to catch both None and NaN (pandas uses NaN for missing values
    # in numeric/object columns, so `is None` alone misses them).
    for field in ["order_id", "customer_id", "product_id", "total_amount", "created_at"]:
        val = order.get(field)
        if val is None or pd.isna(val):
            violations.append(f"null_required_field:{field}")

    if violations:  # early exit — can't do financial checks with nulls
        return False, violations

    # Rule 2: Financial sanity
    if float(order["total_amount"]) <= 0:
        violations.append(f"non_positive_total:{order['total_amount']}")
    if order.get("quantity", 1) <= 0:
        violations.append(f"non_positive_quantity:{order.get('quantity')}")
    if order.get("unit_price", 1) <= 0:
        violations.append(f"non_positive_unit_price:{order.get('unit_price')}")
    discount_pct = float(order.get("discount_pct", 0))
    if not (0 <= discount_pct <= 1):
        violations.append(f"invalid_discount_pct:{discount_pct}")

    # Rule 3: Valid status
    status = str(order.get("status", "")).lower()
    if status not in VALID_STATUSES:
        violations.append(f"invalid_status:{status}")

    # Rule 4: Timestamp not in future (with 5min tolerance)
    try:
        created_at = datetime.fromisoformat(order["created_at"].replace("Z", "+00:00"))
        if created_at.tzinfo is None:
            created_at = created_at.replace(tzinfo=timezone.utc)
        if created_at > datetime.now(timezone.utc) + timedelta(minutes=5):
            violations.append(f"future_timestamp:{order['created_at']}")
    except (ValueError, AttributeError):
        violations.append(f"unparseable_timestamp:{order.get('created_at')}")

    return len(violations) == 0, violations


def compute_order_value_tier(total_amount: float) -> str:
    """Derived column — same logic as Spark CASE WHEN in orders_etl.py."""
    if total_amount < 50:
        return "low"
    elif total_amount < 200:
        return "medium"
    elif total_amount < 500:
        return "high"
    else:
        return "premium"


def compute_partition_key(created_at_str: str) -> dict:
    """Extract partition columns from ISO-8601 timestamp."""
    dt = datetime.fromisoformat(created_at_str.replace("Z", "+00:00"))
    return {"year": dt.year, "month": dt.month, "day": dt.day}


def aggregate_batch_kpis(orders: list[dict]) -> dict:
    """Compute the KPIs written to DynamoDB — mirrors _update_kpis() in stream_processor."""
    valid = [o for o in orders if validate_order(o)[0]]
    if not valid:
        return {}

    df = pd.DataFrame(valid)
    df["total_amount"] = df["total_amount"].astype(float)

    status_counts = df["status"].value_counts().to_dict()
    category_revenue = df.groupby("category")["total_amount"].sum()
    top_category = category_revenue.idxmax() if not category_revenue.empty else "unknown"

    return {
        "orders_today": len(valid),
        "revenue_today": round(df["total_amount"].sum(), 2),
        "avg_order_value": round(df["total_amount"].mean(), 2),
        "top_category": top_category,
        "status_breakdown": status_counts,
    }


# =============================================================================
# FIXTURES
# =============================================================================

def make_valid_order(**overrides) -> dict:
    base = {
        "order_id": "test-001",
        "customer_id": 42,
        "product_id": 3,
        "product_name": "Coffee Maker",
        "category": "home",
        "quantity": 2,
        "unit_price": 129.99,
        "discount_pct": 0.10,
        "discount_amount": 26.00,
        "tax_amount": 10.40,
        "total_amount": 243.98,
        "status": "confirmed",
        "created_at": datetime.now(timezone.utc).isoformat(),
        "updated_at": datetime.now(timezone.utc).isoformat(),
        "shipping_country": "US",
        "shipping_city": "New York",
        "schema_version": "1.0",
    }
    base.update(overrides)
    return base


# =============================================================================
# DATA QUALITY TESTS
# =============================================================================

class TestDataQuality:

    def test_valid_order_passes(self):
        order = make_valid_order()
        is_valid, violations = validate_order(order)
        assert is_valid, f"Expected valid, got violations: {violations}"

    def test_null_order_id_fails(self):
        order = make_valid_order(order_id=None)
        is_valid, violations = validate_order(order)
        assert not is_valid
        assert any("order_id" in v for v in violations)

    def test_null_total_amount_fails(self):
        order = make_valid_order(total_amount=None)
        is_valid, violations = validate_order(order)
        assert not is_valid
        assert any("total_amount" in v for v in violations)

    def test_zero_total_amount_fails(self):
        order = make_valid_order(total_amount=0)
        is_valid, violations = validate_order(order)
        assert not is_valid
        assert any("non_positive_total" in v for v in violations)

    def test_negative_total_amount_fails(self):
        order = make_valid_order(total_amount=-50.00)
        is_valid, violations = validate_order(order)
        assert not is_valid

    def test_invalid_status_fails(self):
        order = make_valid_order(status="unknown_status")
        is_valid, violations = validate_order(order)
        assert not is_valid
        assert any("invalid_status" in v for v in violations)

    def test_all_valid_statuses_pass(self):
        for status in VALID_STATUSES:
            order = make_valid_order(status=status)
            is_valid, violations = validate_order(order)
            assert is_valid, f"Status '{status}' should be valid but got: {violations}"

    def test_future_timestamp_fails(self):
        future = (datetime.now(timezone.utc) + timedelta(hours=2)).isoformat()
        order = make_valid_order(created_at=future)
        is_valid, violations = validate_order(order)
        assert not is_valid
        assert any("future_timestamp" in v for v in violations)

    def test_5_minute_tolerance_passes(self):
        """Allow up to 5 minutes in the future (clock skew)."""
        slightly_future = (datetime.now(timezone.utc) + timedelta(minutes=3)).isoformat()
        order = make_valid_order(created_at=slightly_future)
        is_valid, _ = validate_order(order)
        assert is_valid

    def test_invalid_discount_pct_fails(self):
        order = make_valid_order(discount_pct=1.5)  # 150% discount is invalid
        is_valid, violations = validate_order(order)
        assert not is_valid
        assert any("invalid_discount_pct" in v for v in violations)

    def test_multiple_violations_collected(self):
        """All violations should be reported in one pass, not just the first."""
        order = make_valid_order(
            total_amount=-10,
            status="invalid_status",
            quantity=0,
        )
        is_valid, violations = validate_order(order)
        assert not is_valid
        assert len(violations) >= 3, f"Expected multiple violations, got: {violations}"

    def test_batch_rejection_rate(self):
        """If >5% of orders are bad, it's a data pipeline problem."""
        orders = [make_valid_order(order_id=str(i)) for i in range(95)]
        bad = [make_valid_order(order_id=str(i + 95), total_amount=-1) for i in range(6)]
        all_orders = orders + bad

        valid_count = sum(1 for o in all_orders if validate_order(o)[0])
        rejection_rate = (len(all_orders) - valid_count) / len(all_orders) * 100
        assert rejection_rate > 5.0, "Should detect >5% rejection rate"


# =============================================================================
# TRANSFORMATION TESTS
# =============================================================================

class TestTransformations:

    def test_order_value_tier_low(self):
        assert compute_order_value_tier(30.00) == "low"
        assert compute_order_value_tier(49.99) == "low"

    def test_order_value_tier_medium(self):
        assert compute_order_value_tier(50.00) == "medium"
        assert compute_order_value_tier(199.99) == "medium"

    def test_order_value_tier_high(self):
        assert compute_order_value_tier(200.00) == "high"
        assert compute_order_value_tier(499.99) == "high"

    def test_order_value_tier_premium(self):
        assert compute_order_value_tier(500.00) == "premium"
        assert compute_order_value_tier(9999.99) == "premium"

    def test_partition_key_extraction(self):
        ts = "2024-01-15T14:32:01.123456+00:00"
        parts = compute_partition_key(ts)
        assert parts == {"year": 2024, "month": 1, "day": 15}

    def test_partition_key_utc_z_suffix(self):
        ts = "2024-06-30T23:59:59Z"
        parts = compute_partition_key(ts)
        assert parts["year"] == 2024
        assert parts["month"] == 6
        assert parts["day"] == 30

    def test_hive_partition_path_format(self):
        """Partition path must use Hive-style format for Athena partition pruning."""
        parts = {"year": 2024, "month": 1, "day": 15}
        path = f"orders/year={parts['year']}/month={parts['month']:02d}/day={parts['day']:02d}/"
        assert path == "orders/year=2024/month=01/day=15/"
        assert "year=" in path
        assert "month=" in path
        assert "day=" in path


# =============================================================================
# KPI AGGREGATION TESTS
# =============================================================================

class TestKpiAggregation:

    def test_orders_count(self):
        orders = [make_valid_order(order_id=str(i)) for i in range(10)]
        kpis = aggregate_batch_kpis(orders)
        assert kpis["orders_today"] == 10

    def test_revenue_sum_is_exact(self):
        """Revenue sum must be exact — test for floating point accumulation errors."""
        orders = [make_valid_order(order_id=str(i), total_amount=100.01) for i in range(10)]
        kpis = aggregate_batch_kpis(orders)
        # float(100.01 × 10) might be 1000.0999... — our round(2) must fix this
        assert abs(kpis["revenue_today"] - 1000.10) < 0.01

    def test_top_category_is_most_common(self):
        orders = [
            make_valid_order(order_id="e1", category="electronics", total_amount=200.00),
            make_valid_order(order_id="e2", category="electronics", total_amount=300.00),
            make_valid_order(order_id="h1", category="home", total_amount=100.00),
        ]
        kpis = aggregate_batch_kpis(orders)
        # electronics has 2× the revenue of home → should be top
        assert kpis["top_category"] == "electronics"

    def test_status_breakdown_counts(self):
        orders = [
            make_valid_order(order_id="p1", status="pending"),
            make_valid_order(order_id="p2", status="pending"),
            make_valid_order(order_id="c1", status="confirmed"),
        ]
        kpis = aggregate_batch_kpis(orders)
        assert kpis["status_breakdown"]["pending"] == 2
        assert kpis["status_breakdown"]["confirmed"] == 1

    def test_invalid_orders_excluded_from_kpis(self):
        """Bad orders should not inflate revenue or order counts."""
        valid = [make_valid_order(order_id="v1", total_amount=100.00)]
        bad = [make_valid_order(order_id="b1", total_amount=-999.00)]  # invalid
        kpis = aggregate_batch_kpis(valid + bad)
        assert kpis["orders_today"] == 1
        assert abs(kpis["revenue_today"] - 100.00) < 0.01

    def test_empty_batch_returns_empty_dict(self):
        kpis = aggregate_batch_kpis([])
        assert kpis == {}

    def test_all_bad_orders_returns_empty(self):
        bad = [make_valid_order(order_id=str(i), total_amount=-1) for i in range(5)]
        kpis = aggregate_batch_kpis(bad)
        assert kpis == {}


# =============================================================================
# PANDAS DATA QUALITY SIMULATION
# =============================================================================

class TestPandasBatchProcessing:
    """
    Simulate the Glue ETL pipeline on a batch of orders using pandas.
    This is what you'd do in a Jupyter notebook to prototype the ETL logic
    before writing the PySpark version.
    """

    def _make_batch_df(self, n_valid=90, n_null=5, n_negative=3, n_bad_status=2) -> pd.DataFrame:
        records = []
        for i in range(n_valid):
            records.append(make_valid_order(order_id=f"valid-{i}"))
        for i in range(n_null):
            records.append(make_valid_order(order_id=None))  # null PK = DQ fail
        for i in range(n_negative):
            records.append(make_valid_order(order_id=f"neg-{i}", total_amount=-50))
        for i in range(n_bad_status):
            records.append(make_valid_order(order_id=f"bad-{i}", status="INVALID"))
        return pd.DataFrame(records)

    def test_batch_dq_metrics(self):
        df = self._make_batch_df()
        total = len(df)

        # Apply DQ: validate each row
        results = [validate_order(row.to_dict()) for _, row in df.iterrows()]
        valid_mask = [r[0] for r in results]
        df_clean = df[valid_mask].copy()

        assert len(df_clean) == 90, f"Expected 90 clean rows, got {len(df_clean)}"
        rejection_rate = (total - len(df_clean)) / total * 100
        assert 9 < rejection_rate < 11, f"Expected ~10% rejection, got {rejection_rate:.1f}%"

    def test_deduplication(self):
        """Deduplication by order_id: keep most recent created_at."""
        now = datetime.now(timezone.utc)
        earlier = (now - timedelta(hours=1)).isoformat()
        later = now.isoformat()

        # Same order_id, two records — simulates Kinesis at-least-once duplicate
        records = [
            make_valid_order(order_id="dup-001", created_at=earlier, total_amount=100.00),
            make_valid_order(order_id="dup-001", created_at=later,   total_amount=100.00),
            make_valid_order(order_id="unique-001", created_at=now.isoformat()),
        ]
        df = pd.DataFrame(records)
        df["created_at"] = pd.to_datetime(df["created_at"], utc=True)

        # Dedup: keep latest created_at per order_id
        df_deduped = df.sort_values("created_at", ascending=False) \
                       .drop_duplicates(subset=["order_id"], keep="first")

        assert len(df_deduped) == 2, f"Expected 2 rows after dedup, got {len(df_deduped)}"

    def test_parquet_column_types(self):
        """Verify that after type coercion, columns have the expected dtypes."""
        df = pd.DataFrame([make_valid_order() for _ in range(5)])
        df["total_amount"] = df["total_amount"].astype(float)
        df["quantity"] = df["quantity"].astype(int)
        df["customer_id"] = df["customer_id"].astype(int)
        df["created_at"] = pd.to_datetime(df["created_at"], utc=True)
        df["has_discount"] = df["discount_amount"] > 0

        assert df["total_amount"].dtype == float
        assert df["quantity"].dtype == int
        assert df["has_discount"].dtype == bool
        assert pd.api.types.is_datetime64_any_dtype(df["created_at"])


if __name__ == "__main__":
    pytest.main([__file__, "-v", "--tb=short"])
