"""
mock_api_server.py — Local mock of the API Gateway + Lambda endpoints
======================================================================

Run this in a terminal while developing the dashboard locally.
It simulates what the deployed Lambda returns so the dashboard
works without any AWS access.

WHY A MOCK SERVER INSTEAD OF POINTING AT THE REAL API?
    During local React development (npm start), you iterate fast —
    change a component, see it instantly in the browser.
    If the API is not yet deployed (CDK still in progress) or you're
    on a plane without internet, you can still develop the full UI.

    The mock returns realistic data with controlled randomness so you
    can see all UI states: growing order count, fluctuating revenue,
    mixed statuses.

HOW IT SIMULATES LIVE DATA:
    Every request to /kpis returns slightly different numbers —
    orders_today increments, revenue_today grows, status counts shift.
    This simulates the stream processor continuously writing to DynamoDB.

USAGE:
    Terminal 1:  python scripts/mock_api_server.py
    Terminal 2:  cd dashboard && npm start
    Browser:     http://localhost:3000

    The dashboard connects to http://localhost:3001 (from .env.development)
    and polls /kpis every 5 seconds. You'll see KPIs update live.

REQUIREMENTS: Python standard library only — no extra packages.
"""

import json
import math
import random
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import urlparse, parse_qs

PORT = 3001

# Simulated state — grows over time as if a real stream processor is running
_start_time = time.time()
_base_orders = 247
_base_revenue = 18432.50


def _simulated_kpis() -> dict:
    """
    Generate KPIs that realistically grow over time.
    Each call returns slightly more orders/revenue than the last,
    simulating a live Kinesis → Lambda → DynamoDB pipeline.
    """
    elapsed = time.time() - _start_time
    # Orders grow at ~10/min (one batch every ~6s in demo mode)
    orders = _base_orders + int(elapsed * 10 / 60)
    # Revenue grows proportionally with some noise
    revenue = _base_revenue + (orders - _base_orders) * random.uniform(140, 280)
    avg = revenue / max(orders, 1)

    # Status breakdown: realistic distribution that shifts slightly each poll
    delivered  = int(orders * random.uniform(0.18, 0.22))
    shipped    = int(orders * random.uniform(0.23, 0.27))
    confirmed  = int(orders * random.uniform(0.19, 0.21))
    processing = int(orders * random.uniform(0.14, 0.16))
    pending    = int(orders * random.uniform(0.13, 0.17))
    cancelled  = orders - delivered - shipped - confirmed - processing - pending

    return {
        "orders_today":     orders,
        "revenue_today":    round(revenue, 2),
        "avg_order_value":  round(avg, 2),
        "batch_size_last":  random.randint(20, 100),
        "top_category":     random.choice(["electronics", "apparel", "home", "fitness"]),
        "last_updated":     time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime()),
        "status_delivered":  delivered,
        "status_shipped":    shipped,
        "status_confirmed":  confirmed,
        "status_processing": processing,
        "status_pending":    pending,
        "status_cancelled":  max(0, cancelled),
    }


def _kpi_history(metric: str, minutes: int) -> list:
    """Return synthetic time-series for the sparkline history endpoint."""
    now = time.time()
    points = []
    for i in range(min(minutes, 60)):
        ts = now - (minutes - i) * 60
        if metric == "revenue_today":
            v = _base_revenue + i * random.uniform(80, 200)
        elif metric == "orders_today":
            v = _base_orders + i * random.randint(5, 15)
        else:
            v = random.uniform(10, 500)
        points.append({"timestamp": time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime(ts)), "value": round(v, 2)})
    return points


class MockHandler(BaseHTTPRequestHandler):

    def log_message(self, fmt, *args):
        # Quieter logging — only show path + status, not full Apache-style log
        print(f"  {self.command} {self.path} → {args[1]}")

    def _send_json(self, status: int, body: dict):
        data = json.dumps(body).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        # CORS headers — required because React (port 3000) calls this server (port 3001)
        # Same-origin policy blocks cross-port requests without these headers.
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.end_headers()
        self.wfile.write(data)

    def do_OPTIONS(self):
        # Preflight CORS request — browser sends this before POST
        self._send_json(200, {})

    def do_GET(self):
        parsed = urlparse(self.path)
        params = parse_qs(parsed.query)
        path = parsed.path

        if path == "/health":
            self._send_json(200, {"status": "healthy (mock)", "source": "local mock server"})

        elif path == "/kpis":
            self._send_json(200, {
                "kpis": _simulated_kpis(),
                "fetched_at": time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime()),
                "data_source": "mock (local dev)",
            })

        elif path == "/kpis/history":
            metric = params.get("metric", ["orders_today"])[0]
            minutes = int(params.get("minutes", [60])[0])
            self._send_json(200, {
                "metric_name": metric,
                "minutes": minutes,
                "data_points": _kpi_history(metric, minutes),
            })

        else:
            self._send_json(404, {"error": f"Unknown path: {path}"})

    def do_POST(self):
        path = urlparse(self.path).path

        if path == "/generate":
            # Read body (ignore it — mock just returns success)
            length = int(self.headers.get("Content-Length", 0))
            body = self.rfile.read(length)
            try:
                data = json.loads(body) if body else {}
                count = int(data.get("count", 50))
            except (json.JSONDecodeError, ValueError):
                count = 50

            self._send_json(200, {
                "message": f"Generated {count} orders (mock — no real Kinesis)",
                "kinesis_success": count,
                "kinesis_failed": 0,
                "stream": "ecommerce-orders-stream (mock)",
                "sample_order": {
                    "order_id": "mock-order-abc123",
                    "total_amount": round(random.uniform(20, 400), 2),
                    "status": random.choice(["pending", "confirmed"]),
                },
            })
        else:
            self._send_json(404, {"error": f"Unknown path: {path}"})


if __name__ == "__main__":
    server = HTTPServer(("localhost", PORT), MockHandler)
    print(f"Mock API server running at http://localhost:{PORT}")
    print(f"")
    print(f"  GET  /health          → health check")
    print(f"  GET  /kpis            → live KPI snapshot (updates each poll)")
    print(f"  GET  /kpis/history    → time-series data")
    print(f"  POST /generate        → simulate order generation")
    print(f"")
    print(f"Dashboard: http://localhost:3000  (run: cd dashboard && npm start)")
    print(f"Press Ctrl+C to stop.")
    print(f"")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nMock server stopped.")
