"""orders-service HTTP server: what runs in the Kubernetes pods.

- POST /orders   price an order (pricing.handle_order)
- GET  /healthz  readiness/liveness
- GET  /metrics  Prometheus text format
Logs are one JSON object per line on stdout, so Fluent Bit can ship errors to the agents.
Configured by env vars set from the GitOps release: RELEASE (version label) and CHAOS.
"""
from __future__ import annotations

import json
import os
import random
import sys
import threading
import time
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from orders_service.pricing import handle_order

RELEASE = os.environ.get("RELEASE", "dev")
CHAOS = os.environ.get("CHAOS", "none")
PORT = int(os.environ.get("PORT", "8080"))

_lock = threading.Lock()
_requests: dict[tuple[str, str], int] = {}  # (code, currency) -> count


def log(level: str, msg: str, **fields: object) -> None:
    record = {"ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "level": level, "service": "orders-service",
              "release": RELEASE, "msg": msg, **fields}
    print(json.dumps(record), flush=True)


def _count(code: int, currency: str) -> None:
    with _lock:
        key = (str(code), currency)
        _requests[key] = _requests.get(key, 0) + 1


def metrics() -> str:
    lines = [
        "# HELP orders_http_requests_total Orders requests by status code and currency.",
        "# TYPE orders_http_requests_total counter",
    ]
    with _lock:
        for (code, currency), n in sorted(_requests.items()):
            lines.append(f'orders_http_requests_total{{code="{code}",currency="{currency}",release="{RELEASE}"}} {n}')
    lines += [
        "# HELP orders_build_info Release currently running in this pod.",
        "# TYPE orders_build_info gauge",
        f'orders_build_info{{release="{RELEASE}",chaos="{CHAOS}"}} 1',
    ]
    return "\n".join(lines) + "\n"


class Handler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args: object) -> None:
        pass

    def _reply(self, code: int, body: bytes, content_type: str = "application/json") -> None:
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        if self.path == "/healthz":
            self._reply(200, b'{"status": "ok"}')
        elif self.path == "/metrics":
            self._reply(200, metrics().encode(), "text/plain; version=0.0.4")
        else:
            self._reply(404, b'{"error": "not found"}')

    def do_POST(self) -> None:
        if self.path != "/orders":
            return self._reply(404, b'{"error": "not found"}')
        currency = "unknown"
        order: dict = {}
        try:
            order = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)) or b"{}")
            currency = str(order.get("currency", "unknown"))[:8]
            if CHAOS == "runtime-bug" and random.random() < 0.35:
                raise TypeError("'NoneType' object is not subscriptable in apply_discounts (chaos=runtime-bug)")
            result = handle_order(order)
        except Exception as exc:  # every failed request is a 500 + an error log line
            _count(500, currency)
            log("error", "order failed", order_id=order.get("id"), currency=currency,
                exception=f"{type(exc).__name__}: {exc}",
                stack=traceback.format_exc(limit=3).strip().splitlines()[-3:])
            return self._reply(500, json.dumps({"error": type(exc).__name__}).encode())
        _count(200, currency)
        self._reply(200, json.dumps(result).encode())


def main() -> None:
    if CHAOS == "crashloop":
        log("error", "fatal: required setting PAYMENTS_URL is missing (chaos=crashloop)")
        sys.exit(1)
    log("info", "orders-service starting", port=PORT, chaos=CHAOS)
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()


if __name__ == "__main__":
    main()
