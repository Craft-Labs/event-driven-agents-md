"""orders-service: price an order. This is the code GitHub Actions "deploys".

The production simulator in triage/production.py loads THIS file at the deployed
commit and sends it synthetic traffic, so a bug pushed here really breaks "production".
Keep it self-contained (standard library only, no relative imports).
"""
from __future__ import annotations

VAT = {"USD": 0.0, "EUR": 0.21, "GBP": 0.20}
SHIPPING = {"USD": 5.0, "EUR": 4.5, "GBP": 4.0}
# Free shipping now depends on the market (finance request FIN-482).
FREE_SHIPPING_FROM = {"USD": 100.0, "EUR": 90.0, "GBP": 80.0}


def order_total(items: list[dict], currency: str) -> float:
    if currency not in VAT:
        raise ValueError(f"unsupported currency {currency!r}")
    subtotal = sum(item["price"] * item["qty"] for item in items)
    shipping = 0.0 if subtotal >= FREE_SHIPPING_FROM[currency] else SHIPPING[currency]
    return round(subtotal * (1 + VAT[currency]) + shipping, 2)


def handle_order(order: dict) -> dict:
    """Request handler: what production calls for every incoming order."""
    total = order_total(order["items"], order["currency"])
    return {"order_id": order["id"], "currency": order["currency"], "total": total}
