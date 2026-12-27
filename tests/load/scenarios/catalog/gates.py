"""Correctness gates and cache/throttling figures for the catalog scenario (Flow 10 §§10.1–10.5)."""

from common import metrics, stage_report, stock

EXPECTED_STAGES = ("10%", "25%", "50%", "100%")


def check(checks, evidence):
    stage_report.check_staged_run(checks, evidence, EXPECTED_STAGES)

    cold = evidence.of("attempt", cache_window="cold")
    warm = [a for a in evidence.measured() if a.get("cache_window") == "warm"]
    checks.confirm("cold cache window recorded", len(cold) >= len(evidence.pairs) and bool(cold),
                   f"{len(cold)} cold attempts across {len(evidence.pairs)} stores")
    checks.confirm("warm cache window recorded", bool(warm), f"{len(warm)} warm attempts")

    source_ips = [f["value"] for f in evidence.of("fact", name="source_ips") if isinstance(f.get("value"), int)]
    checks.confirm("generator source IPs recorded", bool(source_ips) and all(v >= 1 for v in source_ips),
                   f"source_ips={source_ips}")

    if cold:
        cold_ok = sum(1 for a in cold if a["ruling"] == "accept")
        checks.require("cold window had successful reads", cold_ok > 0, f"{cold_ok} of {len(cold)} succeeded")
    if warm:
        warm_ok = sum(1 for a in warm if a["ruling"] == "accept")
        checks.require("warm window had successful reads", warm_ok > 0, f"{warm_ok} of {len(warm)} succeeded")

    conflicts = sum(1 for a in evidence.of("attempt") if a["ruling"] == "conflict")
    checks.require("no unexpected conflicts", not conflicts, f"{conflicts} conflict answers")

    pairs = [stock.audit_flow(checks, evidence, role) for role in evidence.pairs]
    return stock.sum_sales(pairs)


def analyze(evidence):
    """Computes cold vs warm cache windows, IP throttling vs service saturation, stages and targets."""
    cold_attempts = evidence.of("attempt", cache_window="cold")
    cold_fact = next((f["value"] for f in evidence.of("fact", name="cold_window") if isinstance(f.get("value"), dict)), None)
    cold_opened = cold_fact["opened_at"] if cold_fact else (min((a["at"] for a in cold_attempts), default=0.0))
    cold_seconds = cold_fact["seconds"] if cold_fact else 1.0
    cold_summary = metrics.summarize(cold_attempts, cold_opened, cold_seconds)

    warm_attempts = [a for a in evidence.measured() if a.get("cache_window") == "warm"]
    window = evidence.window or (0.0, 1.0)
    warm_summary = metrics.summarize(warm_attempts, window[0], window[1])

    ip_limited = sum(1 for a in warm_attempts if a["status"] == 429 and a.get("code") == "RATE_LIMIT_EXCEEDED")
    overloaded = sum(1 for a in warm_attempts if a["status"] == 429 and a.get("code") == "SERVICE_OVERLOADED")
    server_err_lost = sum(1 for a in warm_attempts if a["status"] == 0 or a["status"] >= 500)
    total = len(warm_attempts)
    source_ips = [f["value"] for f in evidence.of("fact", name="source_ips") if isinstance(f.get("value"), int)]

    if ip_limited and (overloaded or server_err_lost):
        diagnosis = "both_ip_limit_and_saturation"
    elif ip_limited:
        diagnosis = "ip_rate_limit_reached"
    elif overloaded or server_err_lost:
        diagnosis = "service_saturated"
    else:
        diagnosis = "no_throttling_or_saturation"

    throttling = {
        "source_ips": sum(source_ips) if source_ips else None,
        "ip_rate_limited": ip_limited,
        "ip_rate_limited_share": ip_limited / total if total else None,
        "service_overloaded": overloaded,
        "service_overloaded_share": overloaded / total if total else None,
        "server_errors_and_lost": server_err_lost,
        "server_errors_and_lost_share": server_err_lost / total if total else None,
        "diagnosis": diagnosis,
    }
    stages = stage_report.summarize_stages(evidence)
    targets = stage_report.evaluate_targets(evidence, stages)
    return {"cold": cold_summary, "warm": warm_summary, "throttling": throttling, "stages": stages, "targets": targets}


def figures(evidence):
    info = analyze(evidence)
    cold, warm, t = info["cold"], info["warm"], info["throttling"]

    def fmt_window(w):
        p95 = w["latency_ms"]["success"]["p95"]
        rps = w["rps_sustained"]
        return (f"{w['attempts']} attempts, {f'{rps:.1f}' if rps is not None else 'n/a'} rps, "
                f"success p95 {f'{p95:.1f} ms' if p95 is not None else 'n/a'}")

    return {
        "Cache windows": {"cold": fmt_window(cold), "warm": fmt_window(warm)},
        "IP limits vs service saturation": {
            "generator source IPs": t["source_ips"] if t["source_ips"] is not None else "missing",
            "IP rate-limited (429 RATE_LIMIT_EXCEEDED)": t["ip_rate_limited"],
            "service overloaded (429 SERVICE_OVERLOADED)": t["service_overloaded"],
            "server errors and lost responses": t["server_errors_and_lost"],
            "diagnosis": t["diagnosis"],
        },
        **stage_report.format_stage_figures(info["stages"], info["targets"]),
    }
