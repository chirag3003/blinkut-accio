"""catalog: explicit-store product listings with cold and warm cache windows (Flow 10 §10.1)."""

from common import fixtures
from common.settings import SettingsError

PROFILES = {
    "small": {"users": 100, "duration_s": 30},
    "standard": {"users": 1_000, "duration_s": 180},
    "stress": {"users": 5_000, "duration_s": 300},
}
VARIANTS = ()
STORE_COUNT = 5
PAIR_STOCK = 10


def validate(settings):
    if settings["duration_s"] < 4:
        raise SettingsError("DURATION_S must be at least 4 so the four stages can run")


def prepare(settings, api):
    """Seeds fresh stores without reading them, then waits on a probe store so the target stores stay cold."""
    run = settings["run_id"]
    product = f"load-{run}-cat-p"
    pairs = []
    for i in range(STORE_COUNT):
        store = f"load-{run}-cat-s{i}"
        fixtures.seed_pair(api, store, product, PAIR_STOCK, 1)
        pairs.append(fixtures.pair(f"store-{i}", store, product, PAIR_STOCK, False))
    probe_store = f"load-{run}-cat-probe"
    fixtures.seed_pair(api, probe_store, product, PAIR_STOCK, 1)
    fixtures.await_listing(api, probe_store, product, False)
    customers = [{"id": f"guest-{i}", "token": ""} for i in range(settings["users"])]
    return {"customers": customers, "pairs": pairs}
