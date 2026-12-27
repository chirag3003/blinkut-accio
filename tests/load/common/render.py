"""The Markdown of a report, from its summary alone, so that a sanitized summary
gives a sanitized report."""

import json


def run(summary):
    settings, sales = summary["settings"], summary["sales"]
    lines = [f"# {summary['run_id']}: {summary['verdict']}", "", f"**{summary['label']}**", ""]
    if sales:
        lines += ["## Sales", "", *_table(("Figure", "Units"), [(k.replace("_", " "), _text(v)) for k, v in sales.items()])]
        lines += ["", "Oversell is the larger of the two excesses. They observe the same units.", ""]
    for title, values in summary.get("figures", {}).items():
        lines += [f"## {title}", "", *_table(("Figure", "Value"), [(k, _text(v)) for k, v in values.items()]), ""]
    lines += ["## Checks", "", *_table(("Check", "Result", "Detail"), [(c["check"], c["result"], c["detail"]) for c in summary["checks"]])]
    lines += ["", "## Limitations", "", *[f"- {line}." for line in summary["limitations"]], ""]
    lines += _run_facts(summary, settings)
    lines += ["## Outcomes", "", *_table(("Journeys", "Outcome", "Customers"), [
        (role, outcome, n) for role, outcomes in summary["journeys"].items() for outcome, n in outcomes.items()])]
    refusals = summary["refusals"]
    lines += ["", f"Refusals, which are not sales: {refusals['answers'] or 'none'}. "
              f"{refusals['queued_customers']} customers met the waiting room; queue wait s: {_spread(refusals['queue_wait_s'])}.", ""]
    if summary["metrics"]:
        lines += _metrics(summary)
    if summary["stages_run"]:
        lines += ["## Stages as run", "", *_table(("Stage", "Measured", "Target customers", "Target reached", "Customers at end", "Ramp s", "Plateau s", "Status"), [
            (s["name"], "yes" if s["measured"] else "no", s["target"],
             "missed" if s.get("missed_ramp") or s["reached_at"] is None else "yes", s["users_at_end"],
             _number(s["plateau_from"] - s["from"]), _number(s["to"] - s["plateau_from"]), s.get("label", ""))
            for s in summary["stages_run"]]), ""]
    lines += ["## Targets", "", "Initial targets for healthy standard plateaus (Flow 10 §10.5). A miss does not change the verdict.", ""]
    lines += _table(("Scope", "Target", "Limit", "Measured", "Result"), [
        (t["scope"], t["target"], t["limit"], _number(t["measured"]), t["result"]) for t in summary["targets"]])
    lines += ["", *_generator(summary)]
    return "\n".join(lines) + "\n"


def combined(summary):
    """Repeated runs: each one's figures and their median."""
    runs = summary["runs"]
    lines = [f"# {summary['run_id']}: {summary['verdict']}", "", f"**{summary['label']}**", ""]
    lines += _table(("Run", "Verdict", "Started", "Generator saturated or unmeasured"), [
        (r["run_id"], r["verdict"], _text(r["started_at"]), "yes" if r["measurement_limited"] else "no") for r in runs])
    lines += ["", "## Figures", ""]
    lines += _table(("Figure", *[r["run_id"] for r in runs], "Median", "Runs in the median"), [
        (name, *[_number(r["figures"].get(name)) for r in runs], _number(m["value"]), m["runs"])
        for name, m in summary["median"].items()])
    lines += ["", "## Limitations", "", *[f"- {line}." for line in summary["limitations"]]]
    return "\n".join(lines) + "\n"


def _run_facts(summary, settings):
    window, concurrency = summary["window"], summary["concurrency"]
    rows = [
        ("target", settings.get("host")),
        ("deployed revision", settings.get("revision")),
        ("scenario", " ".join(filter(None, (settings.get("scenario"), settings.get("variant"), settings.get("profile"))))),
        ("random seed", settings.get("seed")),
        ("UTC interval", f"{settings.get('started_at')} to {summary['generator'].get('finished_at')}"),
        ("command", f"`{settings.get('command')}`"),
        ("worker processes", settings.get("workers")),
        ("customers, requested / peak at once", f"{concurrency['customers']} / {_text(concurrency['peak_customers'])}"),
        ("seconds until all customers were ready", _number(concurrency["spawn_s"])),
        ("measured seconds", _number(window and window["seconds"])),
        ("drain limit seconds", settings.get("drain_s")),
        ("first requests left within ms", _number(summary.get("dispatch_spread_ms"))),
        ("generator code", settings.get("generator", {}).get("commit")),
        *[(f"operator: {name.replace('_', ' ')}", value if isinstance(value, str) or value is None else json.dumps(value))
          for name, value in summary["operator"].items()],
    ]
    pairs = [(p["role"], p["store_id"], p["product_id"], p["stock"], "flash" if p["is_flash_sale"] else "ordinary") for p in summary["dataset"]]
    return ["## Run", "", *_table(("", ""), [(k, _text(v)) for k, v in rows]), "",
            "## Dataset", "", *_table(("Role", "Store", "Product", "Opening units", "Kind"), pairs), ""]


def _metrics(summary):
    useful, metrics = summary["useful"], summary["metrics"]
    lines = [
        "## Measurements", "",
        f"{_number(useful['reservations_per_s'])} reservations/s, {_number(useful['orders_confirmed_per_s'])} confirmed orders/s, "
        f"{_number(useful['journeys_per_s'])} completed journeys/s. Initiation to confirmation s: {_spread(useful['confirmation_s'])}.", "",
    ]
    routes = {"all": metrics["overall"], **metrics["routes"]}
    stages = {f"{name} ({s['seconds']:.2f} s): {route}": m
              for name, s in metrics["stages"].items() for route, m in {"all": s, **s["routes"]}.items()}
    for title, rows in (("Route", routes), ("Stage and route", stages)):
        lines += _table((title, "Attempts", "RPS", "Peak RPS", "p50 ms", "p95 ms", "p99 ms",
                         "p50 ms of successes", "p95 ms of successes", "p99 ms of successes", "Technical errors"), [
            (name, m["attempts"], _number(m["rps_sustained"]), _number(m["rps_peak"]),
             *(_number(m["latency_ms"][kind][p]) for kind in ("all", "success") for p in ("p50", "p95", "p99")),
             _percent(m["technical_error_rate"])) for name, m in rows.items()])
        lines.append("")
    overall = metrics["overall"]
    lines += _table(("Of all measured attempts", ""), [
        *[(name, _percent(overall[field])) for name, field in (
            ("technical errors: 5xx and lost responses", "technical_error_rate"), ("5xx of completed responses", "http_5xx_rate"),
            ("completed responses other than 2xx", "non_2xx_share"), ("failures as Locust counts them", "locust_failure_rate"))],
        ("contract failures", overall["contract_failures"]),
        *[(name, overall["why"].get(why, 0)) for name, why in (
            ("first attempts", "first"), ("retries after a refusal", "retry"), ("replays after a failure", "replay"))],
    ])
    lines += ["", *_table(("Route", "Answer", "Count"), [
        (name, status, n) for name, m in metrics["routes"].items() for status, n in m["status"].items()]), ""]
    return lines


def _generator(summary):
    lines = ["## Generator", "", *_table(("Worker", "Customers", "CPUs", "Memory MiB", "System", "Clock offset s"), [
        (w["index"], w["customers"], w["cpus"], w["memory_mb"], w["system"], _number(w["clock_offset_s"])) for w in summary["workers"]]), ""]
    lines += _table(("Worker", "Peak CPU % of a core", "Peak host CPU %", "Peak RSS MiB", "Peak host memory %",
                     "Peak sent B/s", "Peak received B/s", "Peak loop lag ms"), [
        (worker, *(_number(p[name]) for name in ("cpu_percent", "host_cpu_percent", "rss_mb", "host_memory_percent",
                                                 "sent_bytes_s", "received_bytes_s", "lag_ms")))
        for worker, p in summary["resources"]["peaks"].items()])
    if summary["resources"]["samples"]:
        lines += ["", "![Generator resources](resources.svg)"]
    return lines


def _table(header, rows):
    def line(cells):
        return "| " + " | ".join(str(c).replace("|", "/").replace("\n", " ") for c in cells) + " |"

    return [line(header), line(["---"] * len(header)), *map(line, rows)]


def _spread(spread):
    if not spread["count"]:
        return "none measured"
    return ", ".join(f"{p} {_number(spread[p])}" for p in ("p50", "p95", "p99")) + f" of {spread['count']}"


def _percent(share):
    return "none measured" if share is None else f"{share:.2%}"


def _number(value):
    return f"{value:.4g}" if isinstance(value, float) and abs(value) < 10 else _text(value)


def _text(value):
    if value is None:
        return "missing"
    return f"{value:.1f}" if isinstance(value, float) else str(value)
