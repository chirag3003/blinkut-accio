"""Turns the evidence of one run into its verdict and the published figures."""

import importlib
import json
from collections import Counter

from common import metrics
from common.evidence import Evidence
from common.verdict import Checks, check_generator

LABELS = {
    "local": "LOCAL RUN. It proves the scripts and the checks. It is not M6 evidence.",
    "deployment": "Run against a deployment.",
}


def evaluate(directory):
    """Returns (verdict, summary)."""
    evidence = Evidence(directory)
    settings, checks = evidence.settings, Checks()
    checks.confirm("settings recorded", bool(settings))
    check_generator(checks, evidence)
    sales = {}
    if settings:
        gates = importlib.import_module(f"scenarios.{settings['scenario'].replace('-', '_')}.gates")
        sales = gates.check(checks, evidence)
    return checks.verdict, {
        "label": LABELS.get(settings.get("target"), "Unknown target."),
        "run_id": settings.get("run_id"),
        "verdict": str(checks.verdict),
        "checks": [{"check": name, "result": str(verdict), "detail": detail} for name, verdict, detail in checks.found],
        "sales": sales,
        "refusals": _refusals(evidence),
        "journeys": {role: dict(Counter(j["outcome"] for j in evidence.of("journey", role=role)))
                     for role in evidence.pairs},
        **_measurements(evidence),
        "facts": [r for r in evidence.records if r["kind"] == "fact"],
        "settings": settings,
        "generator": evidence.generator,
    }


def _refusals(evidence):
    """Answers that turned a customer away. None of them is a sale."""
    measured = evidence.measured()
    turned_away = Counter(a["code"] for a in measured if a["ruling"] in ("shortage", "wait", "conflict"))
    queued = {a["customer"] for a in measured if a["code"] == "WAITING_ROOM"}
    waits = [j["waited_s"] for j in evidence.of("journey")
             if j["customer"] in queued and j.get("waited_s") is not None]
    return {"answers": dict(turned_away), "queued_customers": len(queued), "queue_wait_s": metrics.spread(waits)}


def _measurements(evidence):
    if evidence.window is None:
        return {"window": None, "metrics": None}
    opened, seconds = evidence.window
    measured = evidence.measured()
    starts = sorted(a["at"] for a in evidence.of("attempt", why="first", opening=True))
    reserved = {a["reservation_id"] for a in measured if a["reservation_id"]}
    return {
        "window": {"opened_at": opened, "seconds": seconds},
        "dispatch_spread_ms": (starts[-1] - starts[0]) * 1000 if starts else None,
        "useful": {"reservations_per_s": len(reserved) / seconds},
        "metrics": {
            "overall": metrics.summarize(measured, opened, seconds),
            "routes": metrics.by("route", measured, opened, seconds),
            "stages": metrics.by("stage", measured, opened, seconds),
        },
    }


def write(directory, summary):
    (directory / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    (directory / "report.md").write_text(render(summary))


def render(summary):
    lines = [f"# {summary['run_id']}: {summary['verdict']}", "", f"**{summary['label']}**", ""]
    if summary["sales"]:
        lines += ["## Sales", "", "| Figure | Units |", "| --- | ---: |"]
        lines += [f"| {name.replace('_', ' ')} | {_text(value)} |" for name, value in summary["sales"].items()]
        lines += ["", "Oversell is the larger of the two excesses. They observe the same units.", ""]
    lines += ["## Checks", "", "| Check | Result | Detail |", "| --- | --- | --- |"]
    lines += [f"| {c['check']} | {c['result']} | {c['detail'].replace('|', '/')} |" for c in summary["checks"]]
    lines += ["", "## Outcomes", "", "| Journeys | Outcome | Customers |", "| --- | --- | ---: |"]
    for role, outcomes in summary["journeys"].items():
        lines += [f"| {role} | {outcome} | {n} |" for outcome, n in outcomes.items()]
    refusals = summary["refusals"]
    lines += ["", f"Refusals, which are not sales: {refusals['answers'] or 'none'}. "
              f"{refusals['queued_customers']} customers met the waiting room.", ""]
    if summary["metrics"]:
        lines += _render_metrics(summary)
    return "\n".join(lines) + "\n"


def _render_metrics(summary):
    lines = [
        "## Measurements", "",
        f"Measured for {summary['window']['seconds']:.2f} s. First requests left within {_text(summary['dispatch_spread_ms'])} ms. "
        f"{_text(summary['useful']['reservations_per_s'])} reservations/s.", "",
        "| Route | Attempts | RPS | Peak RPS | p50 ms | p95 ms | p99 ms | p95 ms of successes | Technical errors |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    rows = {"all": summary["metrics"]["overall"], **summary["metrics"]["routes"]}
    for name, m in rows.items():
        latency, errors = m["latency_ms"], m["technical_error_rate"]
        lines.append(f"| {name} | {m['attempts']} | " + " | ".join(map(_text, (
            m["rps_sustained"], m["rps_peak"], *(latency["all"][p] for p in ("p50", "p95", "p99")),
            latency["success"]["p95"]))) + f" | {_percent(errors)} |")
    overall = summary["metrics"]["overall"]
    lines += ["", "| Of all measured attempts | |", "| --- | ---: |"]
    lines += [f"| {name} | {_percent(overall[field])} |" for name, field in (
        ("technical errors: 5xx and lost responses", "technical_error_rate"), ("5xx of completed responses", "http_5xx_rate"),
        ("completed responses other than 2xx", "non_2xx_share"), ("failures as Locust counts them", "locust_failure_rate"))]
    lines += [f"| {name} | {overall['why'].get(why, 0)} |" for name, why in (
        ("first attempts", "first"), ("retries after a refusal", "retry"), ("replays after a failure", "replay"))]
    lines += ["", "| Route | Answer | Count |", "| --- | --- | ---: |"]
    for name, m in summary["metrics"]["routes"].items():
        lines += [f"| {name} | {status} | {n} |" for status, n in m["status"].items()]
    return lines


def _percent(share):
    return "none measured" if share is None else f"{share:.2%}"


def _text(value):
    if value is None:
        return "missing"
    return f"{value:.1f}" if isinstance(value, float) else str(value)
