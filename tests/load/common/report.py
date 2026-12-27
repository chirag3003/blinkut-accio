"""Turns the evidence of one run into its verdict and the published figures."""

import importlib
import json
from collections import Counter

from common import graphs, limits, metrics, render, resources, stage_report
from common.evidence import Evidence
from common.settings import FACTS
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
    sales, figures = {}, {}
    if settings:
        gates = importlib.import_module(f"scenarios.{settings['scenario'].replace('-', '_')}.gates")
        sales = gates.check(checks, evidence)
        if hasattr(gates, "figures"):  # Figures of this scenario: {section: {name: value}}.
            figures = gates.figures(evidence)
    operator = {name: (settings.get("operator") or {}).get(name) for name in FACTS}
    measurements = _measurements(evidence)
    found, limited = limits.limitations(evidence, operator)
    return checks.verdict, {
        "label": LABELS.get(settings.get("target"), "Unknown target."),
        "run_id": settings.get("run_id"),
        "verdict": str(checks.verdict),
        "checks": [{"check": name, "result": str(verdict), "detail": detail} for name, verdict, detail in checks.found],
        "sales": sales,
        "figures": figures,
        "refusals": _refusals(evidence),
        "journeys": {role: dict(Counter(j["outcome"] for j in evidence.of("journey", role=role)))
                     for role in evidence.pairs},
        **measurements,
        "targets": _targets(evidence, measurements["metrics"]),
        "limitations": found,
        "measurement_limited": limited,
        "concurrency": _concurrency(evidence),
        "workers": evidence.of("worker"),
        "resources": _resources(evidence),
        "dataset": list(evidence.pairs.values()),
        "facts": evidence.of("fact"),
        "stages_run": _stages_run(evidence.of("stage"), evidence.measured()),
        "operator": operator,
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
    journeys = evidence.of("journey")
    confirmed = {j["order_id"] for j in journeys if j["outcome"] == "confirmed" and j.get("order_id")}
    return {
        "window": {"opened_at": opened, "seconds": seconds},
        "dispatch_spread_ms": (starts[-1] - starts[0]) * 1000 if starts else None,
        "useful": {
            "reservations_per_s": len(reserved) / seconds,
            "orders_confirmed_per_s": len(confirmed) / seconds,
            "journeys_per_s": len(journeys) / seconds,
            # A scenario that checks out records confirmation_s: initiation to confirmation.
            "confirmation_s": metrics.spread(j["confirmation_s"] for j in journeys if j.get("confirmation_s") is not None),
        },
        "metrics": {
            "overall": metrics.summarize(measured, opened, seconds),
            "routes": metrics.by("route", measured, opened, seconds),
            "stages": _stages(measured, opened, seconds, evidence.of("stage")),
        },
    }


def _stages(measured, opened, seconds, run):
    """Every stage, over its own interval. run holds the "stage" records of a
    staged scenario, whose plateau and ramp are separate intervals. Without them
    a stage lasts from its first attempt to its last answer."""
    planned = {}
    for record in run:
        for name, start, end in ((record["name"], record["plateau_from"], record["to"]),
                                 (f"{record['name']} ramp", record["from"], record["plateau_from"])):
            first, last = planned.get(name, (start, end))
            planned[name] = min(first, start), max(last, end)
    groups = {}
    for attempt in measured:
        groups.setdefault(attempt["stage"] or "unnamed", []).append(attempt)
    stages = {}
    for name, attempts in sorted(groups.items(), key=lambda g: min(a["at"] for a in g[1])):
        start, length = opened, seconds
        if name in planned:
            start, length = planned[name][0], planned[name][1] - planned[name][0]
        elif len(groups) > 1:
            start = min(a["at"] for a in attempts)
            length = max(a["at"] + a["ms"] / 1000 for a in attempts) - start
        stages[name] = metrics.summarize(attempts, start, length) | {
            "seconds": length, "routes": metrics.by("route", attempts, start, length)}
    return stages


def _stages_run(records, measured):
    """Each stage once: the workers ran it together, each with its share."""
    found = {}
    for record in records:
        stage = found.setdefault(record["name"], record)
        if stage is record:
            continue
        missed = None in (stage["reached_at"], record["reached_at"])
        found[record["name"]] = stage | {
            "target": stage["target"] + record["target"], "users_at_end": stage["users_at_end"] + record["users_at_end"],
            "from": min(stage["from"], record["from"]), "plateau_from": min(stage["plateau_from"], record["plateau_from"]),
            "to": max(stage["to"], record["to"]),
            "reached_at": None if missed else max(stage["reached_at"], record["reached_at"]),
        }
    out = []
    for stage in found.values():
        plateau = [a for a in measured if a.get("stage") == stage["name"]]
        missed_ramp, labels, label, establishes_capacity = stage_report.classify_stage(stage, plateau)
        out.append(stage | {"missed_ramp": missed_ramp, "labels": labels, "label": label,
                            "establishes_capacity": establishes_capacity})
    return out


def _targets(evidence, measured):
    rows = []
    if measured:
        rows = limits.targets("run", measured["overall"] | {"routes": measured["routes"]})
        if len(measured["stages"]) > 1:
            rows += [row for name, stage in measured["stages"].items() for row in limits.targets(name, stage)]
    return rows + [limits.projection_target([f["value"] for f in evidence.of("fact", name="projection_lag_s")])]


def _concurrency(evidence):
    """What actually ran at once, and how long the customers took to start."""
    peaks = {}
    for sample in evidence.of("resources"):
        peaks[sample["worker"]] = max(sample["users"], peaks.get(sample["worker"], 0))
    ready = evidence.of("barrier")
    return {
        "customers": evidence.settings.get("users"),
        "peak_customers": max(sum(peaks.values()), sum(b["ready"] for b in ready)) or None,
        "spawn_s": max((b["spawn_s"] for b in ready if "spawn_s" in b), default=None),
    }


def _resources(evidence):
    samples = evidence.of("resources")
    workers = sorted({s["worker"] for s in samples})
    return {"peaks": {str(w): resources.peaks([s for s in samples if s["worker"] == w]) for w in workers}, "samples": samples}


def write(directory, summary):
    (directory / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    (directory / "report.md").write_text(render.run(summary))
    chart = graphs.resources(summary["resources"]["samples"])
    if chart:
        (directory / "resources.svg").write_text(chart)
