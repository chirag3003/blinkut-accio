"""smoke passes only if every customer's purchase was confirmed and audited."""

from collections import Counter

from common.stock import audit_pair
from common.verdict import Verdict, check_barrier

PENDING = ("unknown", "unconfirmed", "refused", "queue_abandoned")


def check(checks, evidence):
    check_barrier(checks, evidence)
    # A purchase moves the stock twice: reserved, then sold.
    facts = audit_pair(checks, evidence, "purchase", state="CONFIRMED", moves=2)
    users = evidence.settings.get("users")
    journeys = evidence.of("journey", role="purchase")
    outcomes = Counter(j["outcome"] for j in journeys)
    checks.confirm("every customer has one outcome",
                   {j["customer"] for j in journeys} == evidence.customers and len(journeys) == users,
                   f"{len(journeys)} outcomes of {users} customers")
    undecided = sum(outcomes[kind] for kind in PENDING)
    checks.confirm("every purchase was decided in time", not undecided, f"{undecided} were not")
    refused = {kind: n for kind, n in outcomes.items() if kind != "confirmed" and kind not in PENDING}
    hint = "; smoke needs MOCK_PAYMENT_PROFILE=success" if "payment_failed" in refused else ""
    checks.require("no purchase was refused", not refused, f"{refused}{hint}" if refused else "")
    orders = Counter(j["order_id"] for j in journeys if j.get("order_id"))
    # Short of confirmations proves nothing unless every customer was told of one.
    otherwise = Verdict.FAILED if outcomes["confirmed"] == users else Verdict.INCONCLUSIVE
    checks.require("one order for each customer", len(orders) == orders.total() == users,
                   f"{len(orders)} distinct orders of {users} customers", otherwise)
    if facts.get("confirmed_units") is not None:  # Without an audit it is already inconclusive.
        checks.require("confirmed units equal the customers", facts["confirmed_units"] == users,
                       f"{facts['confirmed_units']} units confirmed for {users} customers", otherwise)
    lost = sum(a["status"] != 0 and not a["correlated"] for a in evidence.of("attempt"))
    checks.require("every answer carries its correlation ID", not lost, f"{lost} did not")
    final = [f["value"] for f in evidence.of("fact", name="final_availability")]
    checks.confirm("catalog was asked at the end", bool(final))
    checks.require("catalog shows the sellout", final in ([], ["OUT_OF_STOCK"]), f"it shows {final}")
    return facts
