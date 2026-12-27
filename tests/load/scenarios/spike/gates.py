"""Correctness gates, admission, recovery time and ramp target figures for spike (Flow 10 §§10.1–10.5)."""

from collections import defaultdict

from common import metrics, stage_report, stock

EXPECTED_STAGES = ("baseline", "spike", "recovery")


def check(checks, evidence):
    stage_report.check_staged_run(checks, evidence, EXPECTED_STAGES)
    checks.confirm("flash product flag checked",
                   evidence.pairs.get("flash", {}).get("is_flash_sale") is True,
                   f"flash pair is_flash_sale={evidence.pairs.get('flash', {}).get('is_flash_sale')}")

    measured = evidence.measured()
    browse = [a for a in measured if a.get("role") == "browse"]
    browse_stages = {_base_stage(a.get("stage")) for a in browse}
    missing_browse = [s for s in EXPECTED_STAGES if s not in browse_stages]
    checks.confirm("independent browsing ran throughout", not missing_browse,
                   f"no browsing in {', '.join(missing_browse)}" if missing_browse else "")
    if browse:
        browse_ok = sum(1 for a in browse if a["ruling"] == "accept")
        checks.require("browsing had successful reads", browse_ok > 0, f"{browse_ok} of {len(browse)} succeeded")

    flash = [a for a in measured if a.get("role") == "flash" and a["route"] == "POST /api/cart/reserve"]
    checks.confirm("flash demand ran", bool(flash), f"{len(flash)} reserve attempts")
    if flash:
        flash_ok = sum(1 for a in flash if a["ruling"] == "accept")
        checks.require("flash reservations served", flash_ok > 0, f"{flash_ok} of {len(flash)} succeeded")

    conflicts = sum(1 for a in evidence.of("attempt") if a["ruling"] == "conflict")
    checks.require("no unexpected conflicts", not conflicts, f"{conflicts} conflict answers")

    pairs = [stock.audit_flow(checks, evidence, role) for role in evidence.pairs]
    return stock.sum_sales(pairs)


def _base_stage(name):
    if not isinstance(name, str):
        return ""
    return name[:-5] if name.endswith(" ramp") else name


def analyze(evidence):
    """Computes admission, independent browsing by stage, recovery time and missed ramp targets."""
    measured = evidence.measured()
    stages = stage_report.summarize_stages(evidence)
    by_name = {s["name"]: s for s in stages}

    flash_attempts = [a for a in measured if a.get("role") == "flash" and a["route"] == "POST /api/cart/reserve"]
    queued_responses = sum(1 for a in flash_attempts if a.get("code") == "WAITING_ROOM")
    queued_customers = {a["customer"] for a in flash_attempts if a.get("code") == "WAITING_ROOM"}
    flash_journeys = evidence.of("journey", role="flash")
    queue_waits = [j["waited_s"] for j in flash_journeys if j["customer"] in queued_customers and "waited_s" in j]
    admitted = sum(1 for j in flash_journeys if j["outcome"] in ("released", "ok", "sold_out") or j["outcome"].startswith("cancel_"))
    abandoned = sum(1 for j in flash_journeys if j["outcome"] == "queue_abandoned")
    admission = {
        "waiting_room_responses": queued_responses,
        "queued_customers": len(queued_customers),
        "admitted_journeys": admitted,
        "queue_abandoned": abandoned,
        "queue_wait_s": metrics.spread(queue_waits),
        "rate_limited": sum(1 for a in flash_attempts if a.get("code") == "RATE_LIMIT_EXCEEDED"),
        "overloaded": sum(1 for a in flash_attempts if a.get("code") == "SERVICE_OVERLOADED"),
    }

    browsing = {}
    for name in EXPECTED_STAGES:
        s = by_name.get(name)
        b_attempts = [a for a in measured if a.get("role") == "browse" and _base_stage(a.get("stage")) == name]
        opened = s["from"] if s else 0.0
        dur = (s["to"] - s["from"]) if s else 1.0
        browsing[name] = metrics.summarize(b_attempts, opened, max(dur, 0.001))

    recovery = _compute_recovery(measured, by_name.get("baseline"), by_name.get("spike"), by_name.get("recovery"))
    missed = [
        {"stage": s["name"], "target": s["target"], "users_at_end": s["users_at_end"],
         "ramp_s": s["ramp_s"], "actual_ramp_s": s["actual_ramp_s"]}
        for s in stages if s["missed_ramp"]
    ]
    ramp_targets = {"missed": missed, "all_met": not missed}
    targets = stage_report.evaluate_targets(evidence, stages)
    return {
        "admission": admission, "browsing": browsing, "recovery": recovery,
        "ramp_targets": ramp_targets, "stages": stages, "targets": targets,
    }


def _compute_recovery(measured, baseline, spike, recovery):
    base_p95 = baseline["plateau"]["latency_ms"]["all"]["p95"] if baseline else None
    base_err = (baseline["plateau"]["technical_error_rate"] or 0.0) if baseline else 0.0
    spike_p95 = spike["plateau"]["latency_ms"]["all"]["p95"] if spike else None
    rec_p95 = recovery["plateau"]["latency_ms"]["all"]["p95"] if recovery else None

    if not recovery:
        return {"recovered": False, "recovery_time_s": None, "baseline_p95_ms": base_p95,
                "spike_p95_ms": spike_p95, "recovery_p95_ms": rec_p95}

    p95_ceiling = max((base_p95 or 0.0) * 1.5, (base_p95 or 0.0) + 50.0, 50.0)
    err_ceiling = max(0.01, base_err)
    rec_attempts = [a for a in measured if _base_stage(a.get("stage")) == "recovery"]
    buckets = defaultdict(list)
    for a in rec_attempts:
        offset = max(0, int(a["at"] - recovery["from"]))
        buckets[offset].append(a)

    ordered_offsets = sorted(buckets)
    healthy = {}
    for offset in ordered_offsets:
        group = buckets[offset]
        summary = metrics.summarize(group, recovery["from"] + offset, 1.0)
        p95 = summary["latency_ms"]["all"]["p95"]
        err = summary["technical_error_rate"] or 0.0
        overloaded = any(a.get("code") in ("WAITING_ROOM", "SERVICE_OVERLOADED") for a in group)
        healthy[offset] = (p95 is not None and p95 <= p95_ceiling and err <= err_ceiling and not overloaded)

    recovery_time = None
    for i, offset in enumerate(ordered_offsets):
        if healthy[offset] and all(healthy[later] for later in ordered_offsets[i:]):
            recovery_time = float(offset)
            break

    return {
        "recovered": recovery_time is not None,
        "recovery_time_s": recovery_time,
        "baseline_p95_ms": base_p95,
        "spike_p95_ms": spike_p95,
        "recovery_p95_ms": rec_p95,
    }


def figures(evidence):
    info = analyze(evidence)
    adm, rec, ramp = info["admission"], info["recovery"], info["ramp_targets"]
    qw = adm["queue_wait_s"]["p95"]
    browse_rows = {}
    for stage_name, m in info["browsing"].items():
        p95 = m["latency_ms"]["success"]["p95"]
        rps = m["rps_sustained"]
        browse_rows[f"browse during {stage_name}"] = (
            f"{m['attempts']} attempts, {f'{rps:.1f}' if rps is not None else 'n/a'} rps, "
            f"p95 {f'{p95:.1f} ms' if p95 is not None else 'n/a'}"
        )
    return {
        "Admission and waiting room": {
            "waiting room responses (429 WAITING_ROOM)": adm["waiting_room_responses"],
            "queued customers": adm["queued_customers"],
            "admitted flash journeys": adm["admitted_journeys"],
            "queue abandoned": adm["queue_abandoned"],
            "queue wait p95": f"{qw:.2f} s" if qw is not None else "n/a",
        },
        "Independent browsing": browse_rows,
        "Recovery and ramp targets": {
            "recovered to baseline": "yes" if rec["recovered"] else "no",
            "recovery time": f"{rec['recovery_time_s']:.1f} s" if rec["recovery_time_s"] is not None else "not recovered",
            "missed ramp targets": ", ".join(m["stage"] for m in ramp["missed"]) or "none",
        },
        **stage_report.format_stage_figures(info["stages"], info["targets"]),
    }
