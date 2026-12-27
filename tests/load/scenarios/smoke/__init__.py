"""smoke: every customer completes one purchase, before any load (Flow 10 §10.1).

Needs a deployment whose payments all succeed: MOCK_PAYMENT_PROFILE=success.
"""

from common import fixtures

PROFILES = {
    "small": {"users": 5, "duration_s": 15},
    "standard": {"users": 10, "duration_s": 30},
}
VARIANTS = ()


def validate(settings):
    pass


def prepare(settings, api):
    """One unit for each customer, so the product is sold out in the end."""
    run, users = settings["run_id"], settings["users"]
    pair = fixtures.pair("purchase", f"load-{run}-a", f"load-{run}-p", users, False)
    customers = fixtures.seed_pair(api, pair["store_id"], pair["product_id"], users, users)
    fixtures.await_listing(api, pair["store_id"], pair["product_id"], False)
    return {"customers": customers, "pairs": [pair]}
