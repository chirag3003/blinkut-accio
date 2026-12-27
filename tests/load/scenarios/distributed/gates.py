"""Correctness gates and separate reserve/cancel figures for distributed (Flow 10 §§10.1–10.5)."""

from collections import Counter

from common import metrics, stage_report, stock

EXPECTED_STAGES = ("10%", "25%", "50%", "100%")


def check(checks, evidence):
    stage_report.check_staged_run(checks, evidence, EXPECTED_STAGES)
    checks.confirm("multiple store/product pairs seeded", len(evidence.pairs) >= 2,
                   f"{len(evidence.pairs)} pairs")

    measured = evidence.measured()
    reserves = [a for a in measured if a["route"] == "POST /api/cart/reserve"]
    verifies = [a for a in measured if a["route"] == "GET /api/cart"]
    cancels = [a for a in measured if a["route"] == "DELETE /api/cart/reservations/{id}"]

    active_pairs = {a["role"] for a in reserves if a.get("role") in evidence.pairs}
    checks.confirm("customers spread across all pairs",
                   bool(evidence.pairs) and len(active_pairs) == len(evidence.pairs),
                   f"{len(active_pairs)} of {len(evidence.pairs)} pairs received reservations")

    if reserves:
        ok = sum(1 for a in reserves if a["ruling"] == "accept")
        checks.require("reservations succeeded", ok > 0, f"{ok} of {len(reserves)} succeeded")
    checks.confirm("cancellations ran", bool(cancels), f"{len(cancels)} cancellation attempts")
    if cancels:
        ok = sum(1 for a in cancels if a["ruling"] == "accept")
        checks.require("cancellations succeeded", ok > 0, f"{ok} of {len(cancels)} succeeded")
    if verifies:
        ok = sum(1 for a in verifies if a["ruling"] == "accept")
        checks.require("cart verifications succeeded", ok > 0, f"{ok} of {len(verifies)} succeeded")

    conflicts = sum(1 for a in evidence.of("attempt") if a["ruling"] == "conflict")
    checks.require("no unexpected conflicts", not conflicts, f"{conflicts} conflict answers")

    pairs = [stock.audit_flow(checks, evidence, role) for role in evidence.pairs]
    return stock.sum_sales(pairs)


def analyze(evidence):
    """Separates reservation, cart verification and cancellation traffic, plus pair spread and stages."""
    measured = evidence.measured()
    opened, seconds = evidence.window or (0.0, 1.0)
    by_route = {
        "reserve": metrics.summarize([a for a in measured if a["route"] == "POST /api/cart/reserve"], opened, seconds),
        "verify": metrics.summarize([a for a in measured if a["route"] == "GET /api/cart"], opened, seconds),
        "cancel": metrics.summarize([a for a in measured if a["route"] == "DELETE /api/cart/reservations/{id}"], opened, seconds),
    }
    per_pair = Counter(a["role"] for a in measured if a["route"] == "POST /api/cart/reserve" and a["ruling"] == "accept")
    counts = [per_pair.get(role, 0) for role in evidence.pairs]
    spread = {
        "total_pairs": len(evidence.pairs),
        "active_pairs": sum(1 for c in counts if c > 0),
        "min_per_pair": min(counts, default=0),
        "max_per_pair": max(counts, default=0),
        "per_pair": dict(per_pair),
    }
    stages = stage_report.summarize_stages(evidence)
    targets = stage_report.evaluate_targets(evidence, stages)
    return {"traffic": by_route, "pair_spread": spread, "stages": stages, "targets": targets}


def figures(evidence):
    info = analyze(evidence)

    def fmt(m):
        p95 = m["latency_ms"]["success"]["p95"]
        rps = m["rps_sustained"]
        return (f"{m['attempts']} attempts, {f'{rps:.1f}' if rps is not None else 'n/a'} rps, "
                f"success p95 {f'{p95:.1f} ms' if p95 is not None else 'n/a'}")

    t, s = info["traffic"], info["pair_spread"]
    return {
        "Reservation vs cancellation traffic": {
            "reservations (POST /api/cart/reserve)": fmt(t["reserve"]),
            "cart verifications (GET /api/cart)": fmt(t["verify"]),
            "cancellations (DELETE /api/cart/reservations/{id})": fmt(t["cancel"]),
        },
        "Pair spread": {
            "active pairs": f"{s['active_pairs']} of {s['total_pairs']}",
            "accepted reservations per pair": f"min {s['min_per_pair']}, max {s['max_per_pair']}",
        },
        **stage_report.format_stage_figures(info["stages"], info["targets"]),
    }
