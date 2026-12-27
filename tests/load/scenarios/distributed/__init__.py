"""distributed: reservation throughput spread evenly over many store/product pairs (Flow 10 §10.1)."""

import math

from common import fixtures
from common.settings import SettingsError

PROFILES = {
    "small": {"users": 100, "duration_s": 30},
    "standard": {"users": 1_000, "duration_s": 180},
    "stress": {"users": 5_000, "duration_s": 300},
}
VARIANTS = ()
STORES = 5
PRODUCTS_PER_STORE = 2


def validate(settings):
    if settings["duration_s"] < 4:
        raise SettingsError("DURATION_S must be at least 4 so the four stages can run")
    if settings["users"] < 2:
        raise SettingsError("USERS must be at least 2 to spread across multiple pairs")


def prepare(settings, api):
    """Seeds distinct store/product pairs with ample stock and distributes customer creation across them."""
    run, users = settings["run_id"], settings["users"]
    coords = [(s, p) for s in range(STORES) for p in range(PRODUCTS_PER_STORE)]
    pair_count = min(len(coords), users)
    coords = coords[:pair_count]
    stock_each = max(20, math.ceil(users / pair_count) * 3)
    base, extra = divmod(users, pair_count)

    pairs, customers = [], []
    for index, (store_i, product_i) in enumerate(coords):
        store = f"load-{run}-dist-s{store_i}"
        product = f"load-{run}-dist-p{product_i}"
        count = base + (1 if index < extra else 0)
        customers.extend(fixtures.seed_pair(api, store, product, stock_each, count))
        pairs.append(fixtures.pair(f"pair-{index}", store, product, stock_each, False))

    for pair in pairs:
        fixtures.await_listing(api, pair["store_id"], pair["product_id"], False)
    return {"customers": customers, "pairs": pairs}
