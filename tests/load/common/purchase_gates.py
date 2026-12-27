"""The pass conditions of the scenarios that buy: checkout and mixed."""

from common.money import check_money
from common.stock import audit_flow

UNDECIDED = ("unknown", "unconfirmed", "refused", "queue_abandoned", "broken")


def check(checks, evidence):
    """Returns the sales figures, summed over the pairs."""
    pairs = [audit_flow(checks, evidence, role) for role in evidence.pairs]
    check_money(checks, evidence, list(evidence.pairs))
    checks.confirm("the stages ran", bool(evidence.of("stage")) and bool(evidence.window))
    unfinished = [f["value"] for f in evidence.of("fact", name="unfinished_journeys")]
    drained = [0] * evidence.settings.get("workers", 1)  # Each worker says how many it cut off.
    checks.confirm("every journey finished within the drain", unfinished == drained,
                   "" if unfinished == drained else f"unfinished, by worker: {unfinished}")
    journeys = evidence.of("journey")
    checks.confirm("customers made journeys", bool(journeys))
    undecided = sum(j["outcome"] in UNDECIDED for j in journeys)
    checks.confirm("every journey was decided", not undecided, f"{undecided} were not" if undecided else "")
    lost = sum(a["status"] != 0 and not a["correlated"] for a in evidence.of("attempt"))
    checks.require("every answer carries its correlation ID", not lost, f"{lost} did not")
    return _summed(pairs)


def _summed(pairs):
    """None marks a figure that one of the pairs lacks."""
    names = dict.fromkeys(name for pair in pairs for name in pair)
    return {name: None if any(p.get(name) is None for p in pairs) else sum(p[name] for p in pairs) for name in names}
