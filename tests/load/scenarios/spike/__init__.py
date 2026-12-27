"""spike: sudden demand on a flash product alongside independent catalog browsing (Flow 10 §10.1)."""

from common import fixtures
from common.settings import SettingsError

PROFILES = {
    "small": {"users": 200, "duration_s": 60},
    "standard": {"users": 2_000, "duration_s": 300},
    "stress": {"users": 10_000, "duration_s": 300},
}
VARIANTS = ()
BROWSE_SHARE = 20
FLASH_SHARE = 80
BROWSE_STOCK = 10


def validate(settings):
    if settings["duration_s"] < 5:
        raise SettingsError("DURATION_S must be at least 5 so baseline, spike and recovery can run")
    if settings["users"] < 5:
        raise SettingsError("USERS must be at least 5 so 20% can browse independently")


def stage_specs(peak, duration_s):
    """Flow 10 §10.2.1: 10% for 20%, ramp to peak in 5% and hold to 80%, return to 10%."""
    base = max(1, round(peak * 0.1))
    return [
        {"name": "baseline", "users": base, "seconds": duration_s * 0.20, "ramp_s": 0.0},
        {"name": "spike", "users": peak, "seconds": duration_s * 0.60, "ramp_s": duration_s * 0.05},
        {"name": "recovery", "users": base, "seconds": duration_s * 0.20, "ramp_s": 0.0},
    ]


def prepare(settings, api):
    """Seeds one flash pair (existing active flash product) and one independent browse store."""
    run, users = settings["run_id"], settings["users"]
    flash_product = settings["flash_product"]
    fixtures.require_flash_product(api, flash_product)

    flash_stock = max(200, users * 2)
    flash_pair = fixtures.pair("flash", f"load-{run}-spk-flash", flash_product, flash_stock, True)
    browse_pair = fixtures.pair("browse", f"load-{run}-spk-browse", f"load-{run}-spk-bp", BROWSE_STOCK, False)

    fixtures.seed_pair(api, browse_pair["store_id"], browse_pair["product_id"], BROWSE_STOCK, 1)
    customers = fixtures.seed_pair(api, flash_pair["store_id"], flash_product, flash_stock, users)

    fixtures.await_listing(api, flash_pair["store_id"], flash_product, True)
    fixtures.await_listing(api, browse_pair["store_id"], browse_pair["product_id"], False)
    return {"customers": customers, "pairs": [flash_pair, browse_pair]}
