"""The pass conditions of Flow 10 §10.4. Every one must hold."""

from collections import Counter

from common.stock import audit_pair
from common.verdict import Verdict, check_barrier

DEFINITE = {"ok", "sold_out"}


def check(checks, evidence):
    settings = evidence.settings
    check_barrier(checks, evidence)
    facts = audit_pair(checks, evidence, "contest", state="ACTIVE", moves=1)
    _outcomes(checks, evidence, settings)
    met_queue = len(evidence.of("attempt", role="contest", code="WAITING_ROOM"))
    if settings.get("variant") == "ordinary":
        checks.require("ordinary product has no waiting room", not met_queue, f"{met_queue} WAITING_ROOM answers")
    checks.confirm("product flag checked", evidence.pairs.get("contest", {}).get("is_flash_sale") is (settings.get("variant") == "flash"))
    _idempotency(checks, evidence)
    return facts


def _outcomes(checks, evidence, settings):
    journeys = evidence.of("journey", role="contest")
    outcomes = Counter(j["outcome"] for j in journeys)
    customers = Counter(j["customer"] for j in journeys)
    recorded = set(customers) == evidence.customers and len(journeys) == settings.get("users")
    checks.confirm("every customer has one outcome", recorded, f"{len(customers)} of {settings.get('users')} customers")
    first = Counter(a["customer"] for a in evidence.of("attempt", role="contest", why="first"))
    checks.confirm("every customer made one logical request", set(first) == evidence.customers and set(first.values()) == {1},
                   f"{first.total()} first attempts by {len(first)} customers")
    checks.require("no unexpected refusal", not outcomes["conflict"], f"{outcomes['conflict']} conflicts")
    checks.confirm("every response reconciled", not outcomes["unknown"], f"{outcomes['unknown']} customers never got an answer")
    late = outcomes["queue_abandoned"] + outcomes["refused"]
    checks.confirm("everybody was served within the window", not late, f"{late} customers were still turned away at the deadline")

    stock = settings.get("stock")
    secured = {j["customer"] for j in journeys if j["outcome"] == "ok"}
    # Told that nothing is left although units remained: a wrong answer, not a
    # lack of evidence.
    wrongly_refused = recorded and set(outcomes) <= DEFINITE
    checks.require("full sellout to distinct customers", bool(secured) and len(secured) == stock,
                   f"{len(secured)} of {stock} units secured",
                   Verdict.FAILED if wrongly_refused else Verdict.INCONCLUSIVE)


def _idempotency(checks, evidence):
    """The keyed request and its replays, on a pair of their own."""
    audit_pair(checks, evidence, "idempotency", state="ACTIVE", moves=1)
    answers = evidence.of("journey", role="idempotency")
    ids = {j["reservation_id"] for j in answers}
    complete = len(answers) >= 2 and all(j["outcome"] == "ok" for j in answers)
    checks.confirm("keyed request replayed", complete, f"{len(answers)} answers")
    checks.require("a replayed key returns one reservation", len(ids - {None}) <= 1, f"{len(ids)} reservations")
