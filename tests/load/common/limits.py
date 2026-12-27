"""The performance targets of Flow 10 §10.5, and what bounds a reading of the figures."""

from common import metrics, resources

# Initial targets for healthy standard plateaus. A miss is reported and does not
# change the verdict, which is about correctness.
TECHNICAL_ERROR_RATE = 0.01
ROUTE_P95_MS = {
    "catalog": ("GET /api/stores/{storeId}/products", 250),
    "reservation": ("POST /api/cart/reserve", 500),
    "checkout initiation": ("POST /api/checkout", 1000),
}
PROJECTION_P95_S = 5


def targets(scope, measured):
    """One row for each target in one scope: the whole run or a stage."""
    rows = [_row(scope, "technical error rate below", TECHNICAL_ERROR_RATE, measured["technical_error_rate"])]
    for name, (route, limit) in ROUTE_P95_MS.items():
        if route in measured["routes"]:
            rows.append(_row(scope, f"{name} p95 ms, successes, at most", limit,
                             measured["routes"][route]["latency_ms"]["success"]["p95"]))
    return rows


def projection_target(lags_s):
    """lags_s are the "projection_lag_s" facts that a scenario recorded."""
    return _row("run", "stock projection p95 s, at most", PROJECTION_P95_S, metrics.spread(lags_s)["p95"])


def _row(scope, target, limit, value):
    below = target.endswith("below")
    met = None if value is None else value < limit if below else value <= limit
    return {"scope": scope, "target": target, "limit": limit, "measured": value,
            "result": "not measured" if met is None else "met" if met else "missed"}


def limitations(evidence, operator):
    """(what bounds the figures, whether the generator may have bounded them)."""
    settings = evidence.settings
    saturated = []
    if evidence.window is not None:
        saturated = resources.saturation(evidence.of("resources"), settings.get("workers", 1),
                                         settings.get("saturation_percent", 90), operator.get("generator_network_mbit"))
    found = [f"{what}. This limits the measurement, and is not the capacity of the system under test" for what in saturated]
    if settings.get("target") == "local":
        found.append("generator and system share a private network or machine: no figure is M6 evidence")
    if not operator.get("generator_network_mbit"):
        found.append("the generator's link speed was not given, so network saturation is not judged")
    missing = [name for name, value in operator.items() if value is None and name != "generator_network_mbit"]
    if missing:
        found.append(f"not given by the operator: {', '.join(missing)}")
    return found, bool(saturated)
