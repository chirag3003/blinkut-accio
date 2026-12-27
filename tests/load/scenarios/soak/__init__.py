"""soak: steady browsing, reserve/cancel cycles and bounded checkout with cohort renewal (Flow 10 §10.1)."""

import base64
import json
import time

from common import fixtures
from common.settings import SettingsError

PROFILES = {
    "small": {"users": 50, "duration_s": 120},
    "standard": {"users": 500, "duration_s": 600},
    "stress": {"users": 1_000, "duration_s": 1_800},
}
VARIANTS = ()
WEIGHTS = {"browse": 50, "cycle": 40, "checkout": 10}
DEFAULT_ACCESS_TTL_S = 900.0  # Flow 10 §10.3 #5: default 15 min.
BROWSE_STOCK = 10


def validate(settings):
    if settings["duration_s"] < 4:
        raise SettingsError("DURATION_S must be at least 4")
    if settings["users"] < 3:
        raise SettingsError("USERS must be at least 3 so browsing, cycling and checkout can all run")


def warmup_seconds(duration_s):
    """Unmeasured ramp duration before the constant-concurrency steady window."""
    if duration_s < 10:
        return max(1, duration_s // 4)
    return min(30, max(5, duration_s // 10))


def token_lifetime(token, *, now=None, default_ttl=DEFAULT_ACCESS_TTL_S):
    """Reads exp/iat from a JWT payload without verification or logging. Falls back to default_ttl."""
    now = time.time() if now is None else now
    parts = token.split(".") if isinstance(token, str) else []
    if len(parts) == 3:
        try:
            padded = parts[1] + "=" * (-len(parts[1]) % 4)
            claims = json.loads(base64.urlsafe_b64decode(padded))
            exp = claims.get("exp")
            iat = claims.get("iat")
            if isinstance(exp, (int, float)):
                ttl = float(exp - iat) if isinstance(iat, (int, float)) and exp > iat else max(1.0, float(exp - now))
                return float(exp), ttl
        except (ValueError, TypeError):
            pass
    return now + default_ttl, float(default_ttl)


def rotation_schedule(access_ttl_s, duration_s):
    """Returns (rotate_every_s, min_remaining_s) so cohorts renew well before tokens expire."""
    max_interval = min(600.0, access_ttl_s * (2.0 / 3.0))
    rotate_every = min(max_interval, max(20.0, duration_s / 2.0)) if duration_s >= 20 else max_interval
    min_remaining = min(access_ttl_s * 0.2, max(10.0, access_ttl_s * 0.15))
    return rotate_every, min_remaining


def prepare(settings, api):
    """Seeds independent browse, reserve/cancel and bounded checkout pairs."""
    run, users, duration_s = settings["run_id"], settings["users"], settings["duration_s"]
    checkout_users = max(1, round(users * WEIGHTS["checkout"] / sum(WEIGHTS.values())))
    cycle_stock = max(30, users * 2)
    checkout_stock = max(50, checkout_users * max(10, duration_s // 4))

    browse_pair = fixtures.pair("browse", f"load-{run}-soak-browse", f"load-{run}-soak-pb", BROWSE_STOCK, False)
    cycle_pair = fixtures.pair("cycle", f"load-{run}-soak-cycle", f"load-{run}-soak-pc", cycle_stock, False)
    checkout_pair = fixtures.pair("checkout", f"load-{run}-soak-checkout", f"load-{run}-soak-po", checkout_stock, False)

    fixtures.seed_pair(api, browse_pair["store_id"], browse_pair["product_id"], BROWSE_STOCK, 1)
    fixtures.seed_pair(api, checkout_pair["store_id"], checkout_pair["product_id"], checkout_stock, 1)
    customers = fixtures.seed_pair(api, cycle_pair["store_id"], cycle_pair["product_id"], cycle_stock, users)

    for pair in (browse_pair, cycle_pair, checkout_pair):
        fixtures.await_listing(api, pair["store_id"], pair["product_id"], False)
    return {"customers": customers, "pairs": [browse_pair, cycle_pair, checkout_pair]}
