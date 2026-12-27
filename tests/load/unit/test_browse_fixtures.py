"""Fixture preparation and validation tests for catalog, distributed, spike and soak."""

import unittest

from common import fixtures, settings
from common.fixtures import SetupError
from common.settings import SettingsError
from scenarios import catalog, distributed, soak, spike
from unit.test_fixtures import Gateway


class BrowseFixturesTests(unittest.TestCase):
    def test_catalog_seeds_fresh_stores_and_awaits_probe_so_targets_stay_cold(self):
        gw = Gateway()
        run, = settings.resolve({"scenario": "catalog", "profile": "small", "users": "12", "run_id": "cat", "host": "http://127.0.0.1:8080"})
        fx = catalog.prepare(run, gw)
        self.assertEqual(len(fx["pairs"]), catalog.STORE_COUNT)
        self.assertEqual(len(fx["customers"]), 12)
        self.assertTrue(all(c["token"] == "" for c in fx["customers"]))
        # STORE_COUNT target stores + 1 probe store = STORE_COUNT + 1 setups.
        self.assertEqual(len(gw.setups), catalog.STORE_COUNT + 1)
        self.assertTrue(gw.setups[-1]["store_id"].endswith("-probe"))

    def test_distributed_spreads_setup_across_distinct_pairs(self):
        gw = Gateway()
        run, = settings.resolve({"scenario": "distributed", "profile": "small", "users": "25", "run_id": "dist", "host": "http://127.0.0.1:8080"})
        fx = distributed.prepare(run, gw)
        self.assertEqual(len(fx["pairs"]), distributed.STORES * distributed.PRODUCTS_PER_STORE)
        self.assertEqual(len(fx["customers"]), 25)
        self.assertEqual(len({(p["store_id"], p["product_id"]) for p in fx["pairs"]}), len(fx["pairs"]))
        self.assertNotIn("t-load", repr(fixtures.without_tokens(fx)))

    def test_spike_requires_existing_flash_product_and_seeds_independent_browse_store(self):
        gw = Gateway()
        run = settings.resolve({"scenario": "spike", "profile": "small", "users": "20", "run_id": "spk", "host": "http://127.0.0.1:8080"})[0]
        run["flash_product"] = "product-01"
        fx = spike.prepare(run, gw)
        pairs = {p["role"]: p for p in fx["pairs"]}
        self.assertTrue(pairs["flash"]["is_flash_sale"])
        self.assertFalse(pairs["browse"]["is_flash_sale"])
        self.assertNotEqual(pairs["flash"]["store_id"], pairs["browse"]["store_id"])
        self.assertEqual(len(fx["customers"]), 20)

        gw2 = Gateway()
        run["flash_product"] = "product-missing"
        with self.assertRaises(SetupError):
            spike.prepare(run, gw2)
        self.assertEqual(gw2.setups, [])

    def test_soak_seeds_browse_cycle_and_bounded_checkout_pairs(self):
        gw = Gateway()
        run, = settings.resolve({"scenario": "soak", "profile": "small", "users": "30", "run_id": "sk", "host": "http://127.0.0.1:8080"})
        fx = soak.prepare(run, gw)
        roles = {p["role"] for p in fx["pairs"]}
        self.assertEqual(roles, {"browse", "cycle", "checkout"})
        self.assertEqual(len(fx["customers"]), 30)
        self.assertNotIn("t-load", repr(fixtures.without_tokens(fx)))

    def test_all_four_scenarios_use_disjoint_stores_with_same_run_id(self):
        stores = set()
        for scenario_name, mod in (("catalog", catalog), ("distributed", distributed), ("spike", spike), ("soak", soak)):
            gw = Gateway()
            run = settings.resolve({"scenario": scenario_name, "profile": "small", "users": "10", "run_id": "t", "host": "http://127.0.0.1:8080"})[0]
            run["flash_product"] = "product-01"
            fx = mod.prepare(run, gw)
            pair_stores = {p["store_id"] for p in fx["pairs"]}
            self.assertTrue(stores.isdisjoint(pair_stores), (scenario_name, stores & pair_stores))
            stores |= pair_stores

    def test_invalid_overrides_rejected(self):
        for opts in (
            {"scenario": "catalog", "duration_s": "2"},
            {"scenario": "distributed", "users": "1"},
            {"scenario": "spike", "users": "2"},
            {"scenario": "soak", "users": "2"},
        ):
            with self.subTest(opts=opts), self.assertRaises(SettingsError):
                settings.resolve({"host": "http://127.0.0.1:8080"} | opts)


if __name__ == "__main__":
    unittest.main()
