"""Correctness gates, cohort renewal checks, identity checks and growth/backlog figures for soak."""

from collections import Counter, defaultdict

from common import metrics, stage_report, stock


def check(checks, evidence):
    stage_report.check_staged_run(checks, evidence, ("steady",))
    warmups = [s for s in evidence.of("stage") if s.get("name") == "warmup" and not s.get("measured", True)]
    checks.confirm("warmup stage ran before measurement", bool(warmups),
                   "" if warmups else "no unmeasured warmup stage recorded")

    duration_s = evidence.settings.get("duration_s", 0)
    renewals = [f["value"] for f in evidence.of("fact", name="cohort_renewal") if isinstance(f.get("value"), dict)]
    if duration_s >= 20:
        checks.confirm("cohort renewed during soak", bool(renewals), f"{len(renewals)} renewals")
    if renewals:
        late = [r for r in renewals if not isinstance(r.get("remaining_before_s"), (int, float)) or r["remaining_before_s"] <= 0]
        checks.require("every cohort renewed before token expiry", not late,
                       f"{len(late)} renewed at or after expiry" if late else "")

    unauthorized = sum(1 for a in evidence.of("attempt") if a["status"] == 401)
    checks.require("no expired-token rejections (401)", not unauthorized, f"{unauthorized} HTTP 401 answers")

    switched = _identity_switches(evidence)
    checks.require("identity never changed during an order", not switched,
                   f"{len(switched)} orders changed customer identity: {switched[:3]}" if switched else "")

    checkout_journeys = evidence.of("journey", role="checkout")
    checks.confirm("checkout cohort ran", bool(checkout_journeys), f"{len(checkout_journeys)} checkout journeys")
    undecided = [j for j in checkout_journeys if j["outcome"] in ("unconfirmed", "unknown")]
    checks.confirm("every checkout order decided in time", not undecided, f"{len(undecided)} undecided")
    confirmed = [j for j in checkout_journeys if j["outcome"] == "confirmed"]
    confirmed_orders = Counter(j.get("order_id") for j in confirmed if j.get("order_id"))
    checks.require("one order per confirmed reservation",
                   len(confirmed_orders) == len(confirmed) and all(n == 1 for n in confirmed_orders.values()),
                   f"{len(confirmed_orders)} unique orders for {len(confirmed)} confirmed journeys")

    samples = [f["value"] for f in evidence.of("fact", name="soak_sample") if isinstance(f.get("value"), dict)]
    checks.confirm("growth and backlog sampled over time", len(samples) >= 2, f"{len(samples)} samples")

    measured = evidence.measured()
    for role, label in (("browse", "browsing"), ("cycle", "reserve/cancel"), ("checkout", "checkout")):
        role_attempts = [a for a in measured if a.get("role") == role]
        if role_attempts:
            ok = sum(1 for a in role_attempts if a["ruling"] == "accept")
            checks.require(f"{label} had successful operations", ok > 0, f"{ok} of {len(role_attempts)} succeeded")

    conflicts = sum(1 for a in evidence.of("attempt") if a["ruling"] == "conflict")
    checks.require("no unexpected conflicts", not conflicts, f"{conflicts} conflict answers")

    pairs = [stock.audit_flow(checks, evidence, role) for role in evidence.pairs]
    return stock.sum_sales(pairs)


def _identity_switches(evidence):
    """Returns flow/order IDs where more than one customer identity appeared."""
    by_flow = defaultdict(set)
    by_order = defaultdict(set)
    for a in evidence.of("attempt"):
        if a.get("checkout_flow"):
            by_flow[a["checkout_flow"]].add(a["customer"])
        if a.get("order_id"):
            by_order[a["order_id"]].add(a["customer"])
    bad = [f"flow:{fid}" for fid, owners in by_flow.items() if len(owners) > 1]
    bad += [f"order:{oid}" for oid, owners in by_order.items() if len(owners) > 1]
    return bad


def analyze(evidence):
    """Computes cohort renewals, mid-order identity invariance, growth trends, backlog and stages."""
    renewals = [f["value"] for f in evidence.of("fact", name="cohort_renewal") if isinstance(f.get("value"), dict)]
    remaining = [r["remaining_before_s"] for r in renewals if isinstance(r.get("remaining_before_s"), (int, float))]
    switched = _identity_switches(evidence)
    cohorts = {
        "renewals": len(renewals),
        "min_remaining_before_renewal_s": min(remaining) if remaining else None,
        "mid_order_identity_switches": len(switched),
    }

    samples = sorted(
        [f["value"] for f in evidence.of("fact", name="soak_sample") if isinstance(f.get("value"), dict)],
        key=lambda s: s.get("at", 0.0),
    )
    by_worker = defaultdict(list)
    for s in samples:
        by_worker[s.get("worker", 0)].append(s)
    rss_starts, rss_ends, rss_deltas = [], [], []
    for group in by_worker.values():
        vals = [s["rss_mb"] for s in group if isinstance(s.get("rss_mb"), (int, float))]
        if vals:
            rss_starts.append(vals[0])
            rss_ends.append(vals[-1])
            if len(vals) >= 2:
                rss_deltas.append(vals[-1] - vals[0])
    in_flight = [s["in_flight_orders"] for s in samples if isinstance(s.get("in_flight_orders"), int)]

    # Time-bucket latency and error rate across the measured window.
    measured = evidence.measured()
    opened, seconds = evidence.window or (0.0, 1.0)
    bucket_count = min(6, max(2, int(seconds // 20))) if seconds >= 2 else 2
    bucket_width = max(seconds / bucket_count, 0.001)
    buckets = [[] for _ in range(bucket_count)]
    for a in measured:
        idx = min(bucket_count - 1, max(0, int((a["at"] - opened) / bucket_width)))
        buckets[idx].append(a)
    slices = [metrics.summarize(group, opened + i * bucket_width, bucket_width) for i, group in enumerate(buckets)]
    non_empty_p95 = [s["latency_ms"]["all"]["p95"] for s in slices if s["latency_ms"]["all"]["p95"] is not None]
    non_empty_err = [s["technical_error_rate"] for s in slices if s["technical_error_rate"] is not None]

    growth = {
        "samples": len(samples),
        "rss_start_mb": round(sum(rss_starts), 2) if rss_starts else None,
        "rss_end_mb": round(sum(rss_ends), 2) if rss_ends else None,
        "rss_growth_mb": round(sum(rss_deltas), 2) if rss_deltas else None,
        "latency_p95_start_ms": non_empty_p95[0] if non_empty_p95 else None,
        "latency_p95_end_ms": non_empty_p95[-1] if non_empty_p95 else None,
        "latency_p95_delta_ms": round(non_empty_p95[-1] - non_empty_p95[0], 2) if len(non_empty_p95) >= 2 else None,
        "error_rate_delta": (non_empty_err[-1] - non_empty_err[0]) if len(non_empty_err) >= 2 else None,
        "buckets": slices,
    }

    checkout_journeys = evidence.of("journey", role="checkout")
    confirmed = [j for j in checkout_journeys if j["outcome"] == "confirmed"]
    confirm_times = [j["confirmation_s"] for j in confirmed if isinstance(j.get("confirmation_s"), (int, float))]
    unfinished = sum(f["value"] for f in evidence.of("fact", name="unfinished_journeys") if isinstance(f.get("value"), int))
    expired_count = released_count = 0
    for pair in evidence.pairs.values():
        closing = evidence.audited("closing", pair)
        if closing:
            for r in closing["reservations"]:
                if r["status"] == "EXPIRED":
                    expired_count += 1
                elif r["status"] == "RELEASED":
                    released_count += 1

    backlog = {
        "unfinished_journeys": unfinished,
        "max_in_flight_orders": max(in_flight, default=0),
        "confirmed_orders": len(confirmed),
        "unconfirmed_orders": sum(1 for j in checkout_journeys if j["outcome"] in ("unconfirmed", "unknown")),
        "confirmation_s": metrics.spread(confirm_times),
        "released_reservations": released_count,
        "expired_reservations": expired_count,
    }

    stages = stage_report.summarize_stages(evidence)
    targets = stage_report.evaluate_targets(evidence, stages)
    return {"cohorts": cohorts, "growth": growth, "backlog": backlog, "stages": stages, "targets": targets}


def figures(evidence):
    info = analyze(evidence)
    c, g, b = info["cohorts"], info["growth"], info["backlog"]
    conf_p95 = b["confirmation_s"]["p95"]
    return {
        "Cohort renewal and identity": {
            "cohort renewals": c["renewals"],
            "minimum token lifetime left at renewal": (
                f"{c['min_remaining_before_renewal_s']:.1f} s" if c["min_remaining_before_renewal_s"] is not None else "n/a"
            ),
            "mid-order identity switches": c["mid_order_identity_switches"],
        },
        "Growth and backlog over time": {
            "time-series samples": g["samples"],
            "generator RSS growth": f"{g['rss_growth_mb']:+.2f} MB" if g["rss_growth_mb"] is not None else "n/a",
            "latency p95 drift (start -> end)": (
                f"{g['latency_p95_start_ms']:.1f} -> {g['latency_p95_end_ms']:.1f} ms"
                if g["latency_p95_start_ms"] is not None and g["latency_p95_end_ms"] is not None else "n/a"
            ),
            "peak in-flight checkout orders": b["max_in_flight_orders"],
            "confirmed checkout orders": b["confirmed_orders"],
            "checkout confirmation p95": f"{conf_p95:.2f} s" if conf_p95 is not None else "n/a",
            "released / expired reservations": f"{b['released_reservations']} released, {b['expired_reservations']} expired",
            "unfinished journeys after drain": b["unfinished_journeys"],
        },
        **stage_report.format_stage_figures(info["stages"], info["targets"]),
    }
