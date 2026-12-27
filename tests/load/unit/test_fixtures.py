import os
import unittest
from unittest import mock

from common import fixtures, launch
from common.fixtures import SetupError
from scenarios import hot_sku


class Gateway:
    """Answers like the public API for a sale whose only flash product is product-01."""

    def __init__(self, **spoiled):
        self.products, self.setups, self.spoiled = {"product-01": True}, [], spoiled

    def call(self, method, path, body=None, timeout=None):
        if path == "/api/eval/setup":
            self.setups.append(body)
            self.products.setdefault(body["product_id"], False)
            users = [{"id": f"{body['store_id']}-{n}", "token": f"t-{body['store_id']}-{n}"} for n in range(body["users"])]
            return self.spoiled.get("setup") or (200, {"users": users[self.spoiled.get("lost_users", 0):]})
        if path.startswith("/api/products/"):
            product = path.rsplit("/", 1)[1]
            return (200, {"id": product, "is_flash_sale": self.products[product]}) if product in self.products else (404, {})
        store = path.split("/")[3]
        return 200, {"serviceable": True, "products": [
            {"id": s["product_id"], "is_flash_sale": self.spoiled.get("listed_flash", self.products[s["product_id"]]), "availability": "IN_STOCK"}
            for s in self.setups if s["store_id"] == store]}


def settings(variant, flash_product="product-01"):
    return {"run_id": f"r-{variant}", "variant": variant, "users": 4, "stock": 2, "flash_product": flash_product}


class HotSkuFixtures(unittest.TestCase):
    def test_each_variant_gets_a_fresh_store_seeded_once(self):
        stores = set()
        for variant, product in (("ordinary", "load-r-ordinary-p"), ("flash", "product-01")):
            gateway = Gateway()
            fixture = hot_sku.prepare(settings(variant), gateway)
            contest = fixture["pairs"][0]
            self.assertEqual((contest["product_id"], contest["is_flash_sale"]), (product, variant == "flash"))
            self.assertEqual(gateway.setups[1], {"store_id": contest["store_id"], "product_id": product, "stock": 2, "users": 4})
            self.assertEqual(len(gateway.setups), 2)
            stores |= {pair["store_id"] for pair in fixture["pairs"]}
        self.assertEqual(len(stores), 4)

    def test_a_missing_flash_product_is_never_created(self):
        gateway = Gateway()
        with self.assertRaises(SetupError):
            hot_sku.prepare(settings("flash", "product-99"), gateway)
        self.assertEqual(gateway.setups, [])

    def test_a_wrong_flag_or_customer_count_stops_the_run(self):
        for spoiled in ({"listed_flash": True}, {"lost_users": 1}, {"setup": (404, {})}, {"setup": (503, {})}, {"setup": (200, {"users": None})}):
            with self.subTest(spoiled=spoiled), self.assertRaises(SetupError):
                hot_sku.prepare(settings("ordinary"), Gateway(**spoiled))


class Secrets(unittest.TestCase):
    def test_tokens_are_not_saved(self):
        self.assertNotIn("t-load", repr(fixtures.without_tokens(hot_sku.prepare(settings("ordinary"), Gateway()))))

    def test_the_generator_gets_no_credentials(self):
        given = {"DATABASE_URL": "postgres://u:p@h/d", "DATABASE_URL_FILE": "/run/x", "PAYMENT_WEBHOOK_SECRET": "s", "AUDIT": "ssh h audit", "PATH": "/bin"}
        with mock.patch.dict(os.environ, given, clear=True):
            self.assertEqual(launch.generator_environment(), {"PATH": "/bin"})
