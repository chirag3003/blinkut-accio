"""hot-sku: distinct customers compete for one product at one store (Flow 10 §10.4)."""

from common import fixtures
from common.settings import SettingsError

PROFILES = {
    "small": {"users": 100, "stock": 10},
    "standard": {"users": 1_000, "stock": 100},
    "stress": {"users": 10_000, "stock": 1_000},
}
VARIANTS = ("ordinary", "flash")
REPLAY_STOCK = 2  # A unit to spare, so that a second reservation would show.


def validate(settings):
    if settings["users"] <= settings["stock"]:
        raise SettingsError("USERS must exceed STOCK, or nobody competes")


def prepare(settings, api):
    """Fresh stores for the contest and the keyed replays. Neither is reseeded."""
    run, flash = settings["run_id"], settings["variant"] == "flash"
    product = settings["flash_product"] if flash else f"load-{run}-p"
    if flash:
        fixtures.require_flash_product(api, product)
    contest = fixtures.pair("contest", f"load-{run}-a", product, settings["stock"], flash)
    replays = fixtures.pair("idempotency", f"load-{run}-b", product, REPLAY_STOCK, flash)
    replayer, = fixtures.seed_pair(api, replays["store_id"], product, REPLAY_STOCK, 1)
    customers = fixtures.seed_pair(api, contest["store_id"], product, settings["stock"], settings["users"])
    for pair in (contest, replays):
        fixtures.await_listing(api, pair["store_id"], product, flash)
    return {"customers": customers, "pairs": [contest, replays], "replayer": replayer}
