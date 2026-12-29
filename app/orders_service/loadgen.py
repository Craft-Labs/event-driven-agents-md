"""Synthetic traffic for orders-service: a steady stream of orders in USD, EUR and GBP."""
from __future__ import annotations

import json
import os
import random
import time
import urllib.error
import urllib.request

TARGET = os.environ.get("TARGET", "http://orders-service:8080/orders")
RPS = float(os.environ.get("RPS", "5"))
CURRENCIES = ["USD"] * 5 + ["EUR"] * 3 + ["GBP"] * 2


def main() -> None:
    seq = 0
    while True:
        seq += 1
        order = {
            "id": f"o-{seq}",
            "currency": random.choice(CURRENCIES),
            "items": [{"price": round(random.uniform(3, 60), 2), "qty": random.randint(1, 3)}
                      for _ in range(random.randint(1, 4))],
        }
        req = urllib.request.Request(TARGET, data=json.dumps(order).encode(), method="POST",
                                     headers={"Content-Type": "application/json"})
        try:
            urllib.request.urlopen(req, timeout=5).read()
        except (urllib.error.URLError, OSError):
            pass  # 500s and connection errors are the service's problem, visible in its metrics and logs
        time.sleep(1 / RPS)


if __name__ == "__main__":
    main()
