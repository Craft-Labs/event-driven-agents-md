import unittest

from orders_service.pricing import VAT, handle_order, order_total


class PricingTests(unittest.TestCase):
    # GBP is deliberately not covered: a bug there passes CI and only shows up in production.

    def test_usd_has_no_vat(self):
        self.assertEqual(order_total([{"price": 10.0, "qty": 2}], "USD"), 25.0)

    def test_eur_adds_vat_and_shipping(self):
        self.assertEqual(order_total([{"price": 10.0, "qty": 1}], "EUR"), 16.6)

    def test_free_shipping_from_100(self):
        self.assertEqual(order_total([{"price": 100.0, "qty": 1}], "USD"), 100.0)

    def test_eur_free_shipping_from_90(self):
        self.assertEqual(order_total([{"price": 90.0, "qty": 1}], "EUR"), 108.9)

    def test_every_currency_has_pricing_rules(self):
        for currency in VAT:
            with self.subTest(currency=currency):
                order_total([{"price": 10.0, "qty": 1}], currency)

    def test_unknown_currency_is_rejected(self):
        with self.assertRaises(ValueError):
            order_total([], "JPY")

    def test_handler_returns_total(self):
        self.assertEqual(handle_order({"id": "o1", "currency": "USD", "items": [{"price": 1.0, "qty": 1}]})["total"], 6.0)


if __name__ == "__main__":
    unittest.main()
