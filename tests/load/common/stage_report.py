"""Plateau vs transition analysis, stage labelling, performance targets and cart verification.

Pure Python (no Locust imports), shared by catalog, distributed, spike and soak.
"""

from common import metrics
from common.client import Request

# Initial performance targets for healthy standard plateaus (Flow 10 §10.5).
TARGETS = {
    "technical_error_rate": 0.01,  # Strictly below 1%.
    "catalog_p95_ms": 250.0,
    "reservation_p95_ms": 500.0,
    "checkout_p95_ms": 1000.0,
    "projection_lag_p95_s": 5.0,
}


def cart_request(role, reservation_id=None, pair=None, **facts):
    """GET /api/cart, optionally verifying a specific reservation is listed."""
    def check(body):
        items = body.get("items")
        if not isinstance(items, list):
            return "cart has no items list"
        if reservation_id is not None:
            found = [i for i in items if isinstance(i, dict) and i.get("reservation_id") == reservation_id]
            if not found:
                return f"reservation {reservation_id} missing from cart"
            if pair is not None:
                item = found[0]
                if (item.get("store_id"), item.get("product_id"), item.get("qty")) != (
                        pair["store_id"], pair["product_id"], pair["qty"]):
                    return f"reservation {reservation_id} cart details mismatch"
        return None

    return Request("GET", "/api/cart", check=check, facts={"role": role, **facts})


def check_staged_run(checks, evidence, expected_stages):
    """Shared completeness and correlation gates for staged looping scenarios."""
    window = evidence.window
    checks.confirm("measured window recorded", window is not None and window[1] > 0,
                   "" if window and window[1] > 0 else "no measured window")

    measured_stages = [s["name"] for s in evidence.of("stage", measured=True)]
    missing = [name for name in expected_stages if name not in measured_stages]
    checks.confirm("all expected stages ran", not missing,
                   f"missing stages: {', '.join(missing)}" if missing else "")

    unfinished_facts = [f["value"] for f in evidence.of("fact", name="unfinished_journeys")]
    checks.confirm("drain finished recorded", bool(unfinished_facts),
                   "" if unfinished_facts else "no unfinished_journeys fact")
    if unfinished_facts:
        leftover = sum(v for v in unfinished_facts if isinstance(v, int))
        checks.confirm("no journeys left unfinished after drain", leftover == 0,
                       f"{leftover} journeys still in flight after drain" if leftover else "")

    lost_corr = sum(a["status"] != 0 and not a.get("correlated", False) for a in evidence.of("attempt"))
    checks.require("every answer carries its correlation ID", not lost_corr,
                   f"{lost_corr} did not" if lost_corr else "")


def summarize_stages(evidence):
    """Returns per-stage summaries with plateaus separated from ramp transitions and capacity labels."""
    raw_stages = [s for s in evidence.of("stage") if s.get("measured", True)]
    if not raw_stages:
        return []

    # Merge multi-worker stage records of the same stage name while preserving order.
    grouped = {}
    for s in raw_stages:
        grouped.setdefault(s["name"], []).append(s)

    measured = evidence.measured()
    out = []
    for name, entries in grouped.items():
        began = min(e["from"] for e in entries)
        plateau_from = max(e["plateau_from"] for e in entries)
        ended = max(e["to"] for e in entries)
        target = sum(e["target"] for e in entries)
        users_at_end = sum(e["users_at_end"] for e in entries)
        ramp_s = max(0.0, plateau_from - began)
        plateau_s = max(0.0, ended - plateau_from)

        has_ramp = ramp_s > 0.01
        reached_values = [e["reached_at"] for e in entries]
        reached_at = None if any(r is None for r in reached_values) else max(reached_values)
        missed_ramp = reached_at is None or (has_ramp and reached_at > plateau_from)

        transition_attempts = [a for a in measured if a.get("stage") == f"{name} ramp"]
        plateau_attempts = [a for a in measured if a.get("stage") == name]
        transition_summary = metrics.summarize(transition_attempts, began, ramp_s) if ramp_s > 0 else None
        plateau_summary = metrics.summarize(plateau_attempts, plateau_from, plateau_s)

        labels = _label_plateau(plateau_attempts, missed_ramp)
        establishes_capacity = bool(plateau_attempts) and "depleted_stock" not in labels and "mostly_refusals" not in labels
        if not labels:
            label = "healthy"
        elif not establishes_capacity:
            label = ", ".join(labels) + " (not capacity)"
        else:
            label = ", ".join(labels)

        out.append({
            "name": name,
            "target": target,
            "users_at_end": users_at_end,
            "from": began,
            "plateau_from": plateau_from,
            "to": ended,
            "ramp_s": round(ramp_s, 3),
            "plateau_s": round(plateau_s, 3),
            "reached_at": reached_at,
            "actual_ramp_s": round(reached_at - began, 3) if reached_at is not None else None,
            "missed_ramp": missed_ramp,
            "labels": labels,
            "label": label,
            "establishes_capacity": establishes_capacity,
            "transition": transition_summary,
            "plateau": plateau_summary,
        })
    return out


def classify_stage(stage_record, plateau_attempts):
    """Returns (missed_ramp, labels, label, establishes_capacity) for a merged stage record."""
    ramp_s = max(0.0, stage_record["plateau_from"] - stage_record["from"])
    has_ramp = ramp_s > 0.01
    reached = stage_record.get("reached_at")
    missed_ramp = reached is None or (has_ramp and reached > stage_record["plateau_from"])
    if not stage_record.get("measured", True):
        return missed_ramp, ["ramp_target_missed"] if missed_ramp else [], "warmup", False
    labels = _label_plateau(plateau_attempts, missed_ramp)
    establishes_capacity = bool(plateau_attempts) and "depleted_stock" not in labels and "mostly_refusals" not in labels
    if not labels:
        label = "healthy"
    elif not establishes_capacity:
        label = ", ".join(labels) + " (not capacity)"
    else:
        label = ", ".join(labels)
    return missed_ramp, labels, label, establishes_capacity


def _label_plateau(plateau_attempts, missed_ramp):
    labels = []
    if not plateau_attempts:
        labels.append("no_traffic")
    else:
        reserves = [a for a in plateau_attempts if a.get("route") == "POST /api/cart/reserve"]
        if reserves:
            shortages = sum(1 for a in reserves if a.get("code") == "INSUFFICIENT_STOCK")
            oks = sum(1 for a in reserves if a.get("ruling") == "accept")
            if shortages >= len(reserves) / 2 or (shortages > 0 and oks == 0):
                labels.append("depleted_stock")
        refusals = sum(1 for a in plateau_attempts if a.get("ruling") in ("shortage", "wait", "conflict"))
        if refusals > len(plateau_attempts) / 2:
            labels.append("mostly_refusals")
    if missed_ramp:
        labels.append("ramp_target_missed")
    return labels


def evaluate_targets(evidence, stages):
    """Evaluates Flow 10 §10.5 performance targets without altering the correctness verdict."""
    healthy_names = {s["name"] for s in stages if s["establishes_capacity"]}
    measured = evidence.measured()
    if healthy_names:
        pool = [a for a in measured if a.get("stage") in healthy_names]
        scope = "healthy plateaus"
    else:
        pool = measured
        scope = "all measured (no healthy plateau)"

    checks = []
    if pool:
        overall = metrics.summarize(pool, 0.0, 1.0)
        err = overall["technical_error_rate"]
        if err is not None:
            checks.append({
                "name": "technical_error_rate",
                "threshold": f"< {TARGETS['technical_error_rate']:.1%}",
                "observed": err,
                "met": err < TARGETS["technical_error_rate"],
                "scope": scope,
            })

        route_targets = [
            ("catalog_p95_ms", "GET /api/stores/{storeId}/products", TARGETS["catalog_p95_ms"]),
            ("reservation_p95_ms", "POST /api/cart/reserve", TARGETS["reservation_p95_ms"]),
            ("checkout_p95_ms", "POST /api/checkout", TARGETS["checkout_p95_ms"]),
        ]
        for name, route, limit in route_targets:
            route_attempts = [a for a in pool if a.get("route") == route]
            if not route_attempts:
                continue
            p95 = metrics.summarize(route_attempts, 0.0, 1.0)["latency_ms"]["success"]["p95"]
            if p95 is not None:
                checks.append({
                    "name": name,
                    "threshold": f"<= {limit:.0f} ms",
                    "observed": p95,
                    "met": p95 <= limit,
                    "scope": scope,
                })

    lags = [f["value"] for f in evidence.of("fact", name="projection_lag_s") if isinstance(f.get("value"), (int, float))]
    if lags:
        p95_lag = metrics.spread(lags)["p95"]
        checks.append({
            "name": "projection_lag_p95_s",
            "threshold": f"<= {TARGETS['projection_lag_p95_s']:.0f} s",
            "observed": p95_lag,
            "met": p95_lag <= TARGETS["projection_lag_p95_s"],
            "scope": "measured facts",
        })

    missed = [t for t in checks if not t["met"]]
    return {"targets": checks, "missed": missed, "all_met": not missed}


def format_stage_figures(stages, targets):
    """Formats stage plateaus/transitions and performance target results for gates.figures()."""
    stage_rows = {}
    for s in stages:
        p = s["plateau"]
        p95 = p["latency_ms"]["success"]["p95"]
        rps = p["rps_sustained"]
        t = s["transition"]
        t_attempts = t["attempts"] if t else 0
        stage_rows[f"{s['name']} plateau"] = (
            f"{s['label']}; {p['attempts']} attempts, "
            f"{f'{rps:.1f}' if rps is not None else 'n/a'} rps, "
            f"p95 {f'{p95:.1f} ms' if p95 is not None else 'n/a'} "
            f"(ramp: {t_attempts} attempts in {s['ramp_s']:.1f}s)"
        )
    target_rows = {}
    for t in targets["targets"]:
        obs = f"{t['observed']:.2%}" if "rate" in t["name"] else f"{t['observed']:.1f}"
        status = "met" if t["met"] else "MISSED (does not fail correctness)"
        target_rows[t["name"]] = f"{obs} vs {t['threshold']} — {status} [{t['scope']}]"
    return {
        "Stages (plateaus vs transitions)": stage_rows,
        "Performance targets": target_rows or {"status": "no measured traffic"},
    }
