"""checkout passes only if every order is accounted for and reached an outcome."""

from common import purchase_gates
from common.purchase_figures import figures as purchase_figures


def figures(evidence):
    found = purchase_figures(evidence)
    if "Preparation" in found:
        found["Preparation"]["waves, most by one customer"] = max(
            (j.get("wave", 0) for j in evidence.of("journey")), default=0)
    return found


def check(checks, evidence):
    sales = purchase_gates.check(checks, evidence)
    out = evidence.of("attempt", phase="preparation", code="INSUFFICIENT_STOCK")
    # What follows a sellout measures nothing but refusals.
    checks.confirm("stock lasted the run", not out, f"{len(out)} reservations found no stock" if out else "")
    return sales
