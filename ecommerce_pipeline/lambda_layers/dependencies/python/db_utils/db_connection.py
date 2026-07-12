"""
db_connection.py — Shared Database Connection Utility
======================================================

WHY THIS MODULE EXISTS (the Lambda + RDS connection problem):
    Every Lambda invocation that calls RDS opens a TCP connection:
        Lambda cold start → connect to RDS → execute query → return result
        Next invocation (warm) → REUSE existing connection → execute → return

    db.t3.micro max_connections ≈ 85 (formula: LEAST(DBInstanceClassMemory/9531392, 5000))
    If 20 Lambda instances are running concurrently, each holding 1 connection:
        20 × 1 = 20 connections consumed

    Without the module-level pattern below, EVERY invocation would:
        open connection → query → CLOSE connection
    Closing and re-opening is wasteful (adds ~30-100ms) AND exhausts the
    connection pool faster during connection establishment storms.

THE MODULE-LEVEL CONNECTION PATTERN:
    conn = None          ← defined at module scope (survives warm reuse)

    def get_connection():
        global conn
        if conn is None or conn.closed != 0:
            conn = _new_connection()   ← only called on cold start or reconnect
        return conn

    On a warm Lambda invocation: conn is already set → skips the expensive
    psycopg2 connect() call → saves 30-100ms per warm invocation.

WHY NOT USE AN ORM (SQLAlchemy)?
    ORMs add abstraction, connection pooling, and migration tools — great for
    web apps with persistent servers. For Lambda:
        • Lambda IS the "connection pool" — reserved_concurrent_executions
          limits how many connections exist simultaneously
        • ORMs add cold start weight (import time ~50-200ms extra)
        • Raw psycopg2 is explicit and fast — you see exactly what SQL runs

    In production with many Lambda instances: use RDS Proxy, which sits between
    Lambda and RDS and does connection multiplexing — 1000 Lambda invocations
    can share 20 RDS connections. Cost: ~$0.015/vCPU-hr of the DB instance.

SECRETS MANAGER CACHING:
    Without caching: every Lambda invocation calls secretsmanager.get_secret_value()
    (~10-30ms per call) — even on warm invocations.

    With the AWS Secrets Manager Caching Client (aws_secretsmanager_caching):
        First call: fetches from Secrets Manager, stores in memory
        Subsequent calls within TTL: returns in-memory value (~0ms)
        TTL default: 1 hour. If secret rotates, cache refreshes after TTL.

    We implement manual caching below (simpler, no extra dependency) —
    store the secret dict at module level after first fetch.
"""

import json
import logging
import os
import time
from typing import Optional

import boto3
import psycopg2
import psycopg2.extras  # DictCursor, execute_values

logger = logging.getLogger(__name__)

# ── Module-level state (persists across warm Lambda invocations) ─────────────
_conn: Optional[psycopg2.extensions.connection] = None
_cached_secret: Optional[dict] = None
_secret_fetched_at: float = 0.0
SECRET_CACHE_TTL = 3600  # seconds — refresh secret cache every hour

secretsmanager = boto3.client("secretsmanager")
DB_SECRET_ARN = os.environ.get("DB_SECRET_ARN", "")


def _get_db_credentials() -> dict:
    """
    Fetch DB credentials from Secrets Manager with in-memory caching.
    Returns: {"username": "postgres", "password": "...", "host": "...", "port": 5432}

    The secret stored in Secrets Manager has this shape (set in database_stack.py):
        {"username": "postgres", "password": "<generated>"}

    RDS also injects additional fields when using Credentials.from_secret():
        {"host": "ecommerce-db.xxxx.us-east-1.rds.amazonaws.com",
         "port": 5432, "dbname": "ecommerce"}

    We read host/port from environment as a fallback (set by compute_stack.py).
    """
    global _cached_secret, _secret_fetched_at

    now = time.time()
    if _cached_secret and (now - _secret_fetched_at) < SECRET_CACHE_TTL:
        return _cached_secret

    response = secretsmanager.get_secret_value(SecretId=DB_SECRET_ARN)
    secret = json.loads(response["SecretString"])

    _cached_secret = secret
    _secret_fetched_at = now
    logger.info("Fetched DB credentials from Secrets Manager (cache miss)")
    return secret


def get_connection() -> psycopg2.extensions.connection:
    """
    Return an open, healthy database connection.
    Creates a new connection only on cold start or after a disconnect.

    psycopg2 connection state:
        conn.closed == 0: connection is open
        conn.closed != 0: connection is closed (e.g., DB restart, idle timeout)
        conn.status: IDLE, IN_TRANSACTION, etc.

    We check conn.closed before returning. If the DB restarted (e.g., RDS
    maintenance window), the cached connection is stale and we reconnect.

    connect_timeout=5: fail fast if RDS is unreachable (misconfigured SG,
    RDS stopped, AZ failure). Without a timeout, the TCP handshake could
    hang for 2+ minutes, burning your Lambda timeout.
    """
    global _conn

    if _conn is not None and _conn.closed == 0:
        try:
            # Lightweight liveness check — avoids returning a broken connection
            # that looks open but has been dropped by the server/NAT.
            _conn.cursor().execute("SELECT 1")
            return _conn
        except psycopg2.OperationalError:
            logger.warning("Existing connection failed liveness check, reconnecting")
            _conn = None

    creds = _get_db_credentials()
    _conn = psycopg2.connect(
        host=creds.get("host", os.environ.get("DB_HOST", "")),
        port=int(creds.get("port", 5432)),
        dbname=creds.get("dbname", "ecommerce"),
        user=creds["username"],
        password=creds["password"],
        connect_timeout=5,
        # application_name: visible in pg_stat_activity — useful for debugging
        # "which Lambda function opened this connection?"
        options="-c application_name=stream_processor_lambda",
        sslmode="require",  # always encrypt in transit to RDS
    )
    # autocommit=False (default): every execute() is inside an implicit transaction.
    # We call conn.commit() after successful batch insert, conn.rollback() on error.
    # This means either ALL records in a batch land in RDS, or NONE do (atomicity).
    logger.info("Opened new database connection")
    return _conn


def close_connection():
    """Explicitly close the connection. Call at end of Lambda if you want clean teardown."""
    global _conn
    if _conn and _conn.closed == 0:
        _conn.close()
        _conn = None
