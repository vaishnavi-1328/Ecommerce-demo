"""
bootstrap_rds.py — Run the SQL schema against the deployed RDS instance.
=========================================================================

WHY A SEPARATE BOOTSTRAP SCRIPT AND NOT A LAMBDA?
    Option A: Run schema SQL in a Lambda during CDK deploy (Custom Resource).
        Pro: fully automated, no manual step.
        Con: Lambda inside VPC can't reach RDS during the CDK deploy if RDS
             isn't ready yet. Ordering issues. Hard to debug. Overkill.

    Option B: Run this script locally using an SSH tunnel or bastion host.
        Pro: simple, explicit, easy to debug, re-runnable.
        Con: requires network access to RDS (we handle this below).

    Option C: Use RDS Data API (HTTP endpoint for RDS, no VPC needed).
        Pro: no tunnel needed.
        Con: only available on Aurora Serverless, not regular RDS.

    We use Option B. Since RDS is in a private subnet with no public access,
    we connect via an AWS Systems Manager (SSM) Session Manager port-forward —
    no bastion server needed, no security group change required.

    ALTERNATIVE: temporarily make RDS publicly accessible for bootstrap only,
    then disable. This is what many tutorials do — we don't recommend it for
    anything beyond quick demos.

HOW TO RUN THIS SCRIPT:
    1. Ensure CDK is deployed (RDS is running)
    2. Set up SSM port-forwarding (explained below)
    3. python scripts/bootstrap_rds.py

SSM PORT-FORWARDING SETUP (NO BASTION NEEDED):
    AWS Systems Manager Session Manager lets you tunnel TCP to a VPC resource
    through AWS's control plane — no inbound ports, no public IPs, no SSH keys.

    Terminal 1 (keep running):
        aws ssm start-session \
          --target <EC2_INSTANCE_ID> \
          --document-name AWS-StartPortForwardingSessionToRemoteHost \
          --parameters '{"host":["<RDS_ENDPOINT>"],"portNumber":["5432"],"localPortNumber":["5433"]}'

    For this to work, you need ONE small EC2 instance in the VPC with:
        - SSM Agent installed (Amazon Linux 2 has it pre-installed)
        - IAM role with AmazonSSMManagedInstanceCore policy
        - NO public IP needed (private subnet is fine)

    Terminal 2 (run the schema):
        DB_HOST=127.0.0.1 DB_PORT=5433 python scripts/bootstrap_rds.py

    SIMPLER ALTERNATIVE for a learning project:
        Use AWS CloudShell in the same VPC — CloudShell can be configured to
        run inside a VPC with private subnet access. Or use RDS Query Editor
        (Aurora only) in the AWS Console.

IDEMPOTENCY:
    The SQL uses IF NOT EXISTS and ON CONFLICT DO NOTHING throughout.
    Safe to re-run: won't duplicate data or fail on existing objects.
"""

import json
import os
import sys

import boto3
import psycopg2

# ── Configuration ─────────────────────────────────────────────────────────────
REGION = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
SECRET_NAME = "ecommerce/rds/credentials"
DB_HOST = os.environ.get("DB_HOST", "127.0.0.1")   # use 127.0.0.1 when tunnelling
DB_PORT = int(os.environ.get("DB_PORT", "5433"))    # local tunnel port
DB_NAME = os.environ.get("DB_NAME", "ecommerce")
SCHEMA_FILE = os.path.join(os.path.dirname(__file__), "..", "sql", "01_schema.sql")


def get_credentials() -> dict:
    """Fetch DB password from Secrets Manager (same as Lambda does at runtime)."""
    client = boto3.client("secretsmanager", region_name=REGION)
    response = client.get_secret_value(SecretId=SECRET_NAME)
    return json.loads(response["SecretString"])


def run_schema(conn: psycopg2.extensions.connection) -> None:
    """Execute the schema SQL file against the connected database."""
    with open(SCHEMA_FILE, "r") as f:
        schema_sql = f.read()

    with conn.cursor() as cur:
        cur.execute(schema_sql)
    conn.commit()
    print("Schema applied successfully.")


def verify_schema(conn: psycopg2.extensions.connection) -> None:
    """Query pg_tables to confirm all expected tables exist."""
    with conn.cursor() as cur:
        cur.execute("""
            SELECT tablename
            FROM pg_tables
            WHERE schemaname = 'public'
            ORDER BY tablename
        """)
        tables = [row[0] for row in cur.fetchall()]

    expected = {"customers", "products", "orders", "order_events"}
    missing = expected - set(tables)
    if missing:
        print(f"WARNING: Missing tables: {missing}")
    else:
        print(f"All tables present: {tables}")

    # Check row counts
    for table in expected:
        if table in tables:
            with conn.cursor() as cur:
                cur.execute(f"SELECT COUNT(*) FROM {table}")
                count = cur.fetchone()[0]
            print(f"  {table}: {count} rows")


def main():
    print(f"Fetching credentials from Secrets Manager ({REGION})...")
    try:
        creds = get_credentials()
    except Exception as e:
        print(f"ERROR fetching credentials: {e}")
        print("Ensure you are authenticated with AWS and the secret exists.")
        sys.exit(1)

    print(f"Connecting to {DB_HOST}:{DB_PORT}/{DB_NAME} as {creds['username']}...")
    try:
        conn = psycopg2.connect(
            host=DB_HOST,
            port=DB_PORT,
            dbname=DB_NAME,
            user=creds["username"],
            password=creds["password"],
            connect_timeout=10,
        )
    except psycopg2.OperationalError as e:
        print(f"ERROR connecting to database: {e}")
        print("\nIf RDS is in a private subnet, you need to tunnel first.")
        print("See the SSM port-forwarding instructions at the top of this file.")
        sys.exit(1)

    print("Connected. Applying schema...")
    try:
        run_schema(conn)
        verify_schema(conn)
    finally:
        conn.close()
        print("Connection closed.")


if __name__ == "__main__":
    main()
