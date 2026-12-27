"""mixed: the gates of a purchase run, and what the mix actually was."""

from collections import Counter

from common import purchase_gates
from common.purchase_figures import figures as purchase_figures

check = purchase_gates.check


def figures(evidence):
    found = purchase_figures(evidence)
    measured = evidence.measured()
    routes = Counter(a["route"] for a in measured)
    found["Route mix, % of requests"] = {route: 100 * n / len(measured) for route, n in routes.most_common()}
    kinds = {j["customer"]: j["customer_kind"] for j in evidence.of("journey")}
    found["Customers by journey"] = dict(Counter(kinds.values()))
    opened = evidence.window[0] if evidence.window else 0
    found["Stock depleted after, s"] = {
        role: min((a["at"] - opened for a in evidence.of("attempt", role=role, code="INSUFFICIENT_STOCK")),
                  default="not depleted")
        for role in evidence.pairs}
    return found
