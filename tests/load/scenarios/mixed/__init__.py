"""mixed: browse, reserve, give up or pay, and follow the order (Flow 10 §10.1, §10.2).

One flash pair that half of the purchase journeys go to, and ordinary pairs for
the rest. WEIGHTS are shares of customers, not of requests.
"""

from common import fixtures

PROFILES = {  # stock is the opening units of each pair.
    "small": {"users": 100, "duration_s": 60, "stock": 20},
    "standard": {"users": 1_000, "duration_s": 300, "stock": 1_000},
    "stress": {"users": 5_000, "duration_s": 600, "stock": 10_000},
}
VARIANTS = ()
WEIGHTS = {"browse": 60, "reserve": 25, "checkout": 15}
ORDINARY_PAIRS = 4


def validate(settings):
    pass


def prepare(settings, api):
    """A fresh store for every pair. Each ordinary pair has its own product."""
    run, stock, flash = settings["run_id"], settings["stock"], settings["flash_product"]
    fixtures.require_flash_product(api, flash)
    pairs = [fixtures.pair("flash", f"load-{run}-f", flash, stock, True)]
    pairs += [fixtures.pair(f"ordinary-{n}", f"load-{run}-{n}", f"load-{run}-p{n}", stock, False)
              for n in range(1, ORDINARY_PAIRS + 1)]
    customers = None
    for pair in pairs:  # The first setup signs everybody; the others need one.
        signed = fixtures.seed_pair(api, pair["store_id"], pair["product_id"], stock, 1 if customers else settings["users"])
        customers = customers or signed
    for pair in pairs:
        fixtures.await_listing(api, pair["store_id"], pair["product_id"], pair["is_flash_sale"])
    return {"customers": customers, "pairs": pairs}
