"""checkout: customers buy one reservation after another (Flow 10 §10.1).

Each reservation is made just in time, outside the checkout figures. Meant for
MOCK_PAYMENT_PROFILE=success as a baseline, and for mixed as a realistic run.
"""

from common import fixtures

# stock is enough for every customer to buy throughout.
PROFILES = {
    "small": {"users": 50, "duration_s": 60, "stock": 5_000},
    "standard": {"users": 500, "duration_s": 180, "stock": 100_000},
    "stress": {"users": 2_000, "duration_s": 300, "stock": 600_000},
}
VARIANTS = ()


def validate(settings):
    pass


def prepare(settings, api):
    """One ordinary product at a fresh store, so that no waiting room is in the way."""
    run = settings["run_id"]
    pair = fixtures.pair("purchase", f"load-{run}-c", f"load-{run}-cp", settings["stock"], False)
    customers = fixtures.seed_pair(api, pair["store_id"], pair["product_id"], settings["stock"], settings["users"])
    fixtures.await_listing(api, pair["store_id"], pair["product_id"], False)
    return {"customers": customers, "pairs": [pair]}
