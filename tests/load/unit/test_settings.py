import unittest

from common import settings
from common.settings import SettingsError


def resolve(**options):
    given = {"scenario": "hot-sku", "host": "http://127.0.0.1:8080"} | options
    return settings.resolve(given)


class Resolve(unittest.TestCase):
    def test_the_documented_profiles(self):
        for profile, users, stock in (("small", 100, 10), ("standard", 1000, 100), ("stress", 10000, 1000)):
            for run in resolve(profile=profile):
                self.assertEqual((run["users"], run["stock"]), (users, stock))
        for profile, users, duration in (("small", 5, 15), ("standard", 10, 30)):
            run, = resolve(scenario="smoke", profile=profile)
            self.assertEqual((run["users"], run["duration_s"]), (users, duration))

    def test_small_is_the_default(self):
        self.assertEqual(resolve()[0]["profile"], "small")

    def test_a_hot_product_runs_both_variants_with_ids_of_their_own(self):
        ordinary, flash = resolve(run_id="r1")
        self.assertEqual((ordinary["variant"], flash["variant"]), ("ordinary", "flash"))
        self.assertEqual((ordinary["run_id"], flash["run_id"]), ("r1-ordinary", "r1-flash"))
        self.assertEqual([r["variant"] for r in resolve(variant="flash")], ["flash"])
        self.assertNotEqual(resolve()[0]["run_id"], resolve()[0]["run_id"])

    def test_overrides_come_from_text_and_are_kept(self):
        run = resolve(profile="standard", users="5000", stock="100", seed="7")[0]
        self.assertEqual((run["users"], run["stock"], run["seed"]), (5000, 100, 7))
        self.assertEqual(run["overrides"], {"users": 5000, "seed": 7, "stock": 100})
        self.assertEqual(resolve(users="")[0]["overrides"], {})

    def test_the_target_decides_the_label(self):
        for host in ("http://127.0.0.1:8080", "http://localhost:1", "http://10.0.0.4", "http://[::1]:80"):
            self.assertEqual(resolve(host=host)[0]["target"], "local")
        self.assertEqual(resolve(host="https://1.1.1.1/")[0]["target"], "deployment")
        self.assertEqual(resolve(host="https://1.1.1.1/")[0]["host"], "https://1.1.1.1")

    def test_invalid_input_is_refused(self):
        for options in (
            {"scenario": "nope"}, {"scenario": None}, {"scenario": "../common"}, {"profile": "huge"},
            {"scenario": "smoke", "profile": "stress"},
            {"host": None}, {"host": "blinkut.example.com"}, {"host": "ftp://x"}, {"host": "http://u:p@x"},
            {"host": "https://:secret@x"}, {"host": "https://u@x"}, {"host": "https://@x"},
            {"host": "http://x/api"}, {"host": "http://x?y"},
            {"users": "0"}, {"users": "-1"}, {"users": "many"}, {"users": "1.5"}, {"stock": "0"}, {"seed": "x"},
            {"users": "10", "stock": "10"}, {"stock": "100"},
            {"duration_s": "5"}, {"scenario": "smoke", "stock": "5"}, {"scenario": "smoke", "variant": "flash"},
            {"variant": "both"}, {"run_id": "a/b"}, {"run_id": "A" * 60}, {"window_s": "0"},
        ):
            with self.subTest(options=options), self.assertRaises(SettingsError):
                resolve(**options)
