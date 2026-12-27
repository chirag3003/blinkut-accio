"""The figures of the report that concern orders and payments."""

from collections import Counter
from datetime import datetime

from common import metrics

CHECKOUT = "POST /api/checkout"
POLL = "GET /api/orders/{id}"
STATES = ("CONFIRMED", "PAYMENT_FAILED", "EXPIRED", "CANCELLED", "REFUNDED", "PENDING", "PROCESSING", "REFUND_PENDING")


def figures(evidence):
    money = evidence.closing.get("checkout") or {}
    orders, payments = money.get("orders") or [], money.get("payments") or []
    opened, seconds = evidence.window or (0, 0)
    confirmed = [o for o in orders if o["status"] == "CONFIRMED" and o["confirmed_at"]]
    in_window = sum(opened <= _time(o["confirmed_at"]) < opened + seconds for o in confirmed)
    states = Counter(o["status"] for o in orders)
    measured = evidence.measured()
    initiations = [a for a in measured if a["route"] == CHECKOUT]
    preparation = evidence.of("attempt", phase="preparation")
    found = {
        "Orders": {
            **{state.lower().replace("_", " "): states[state] for state in STATES if state == "CONFIRMED" or states[state]},
            "confirmed per second": in_window / seconds if seconds else None,
        },
        "Checkout initiation": {
            "attempts": len(initiations),
            **_latency(initiations),
            "retries and replays": sum(a["why"] != "first" for a in initiations),
            "polls": sum(a["route"] == POLL for a in measured),
        },
        "Initiation to confirmation, s": {
            **_percentiles("seen by customers", (j["confirmation_s"] for j in evidence.of("journey") if j.get("confirmation_s"))),
            **_percentiles("by the database", (_time(o["confirmed_at"]) - _time(o["created_at"]) for o in confirmed)),
        },
        "Payments": _payments(money, payments, (evidence.settings.get("operator") or {}).get("payment_profile")),
    }
    if preparation:
        began = min(a["at"] for a in preparation)
        span = max(a["at"] + a["ms"] / 1000 for a in preparation) - began
        summary = metrics.summarize(preparation, began, span)
        found["Preparation"] = {
            "requests": len(preparation), "requests per second": summary["rps_sustained"], **_latency(preparation),
            "technical error rate": summary["technical_error_rate"],
        }
    return found


def _payments(money, payments, profile):
    """The profile is the deployment's setting, which only the operator knows (FACTS).
    The audit shows what the provider made of it, payment by payment."""
    attempts = money.get("attempts") or []
    return {
        "profile": profile or "not given",
        "provider scenarios": ", ".join(sorted({p["scenario"] for p in payments})) or None,
        "captured": sum(p["status"] == "SUCCEEDED" for p in payments),
        "declined": sum(p["status"] == "FAILED" for p in payments),
        "unresolved": sum(p["status"] == "PENDING" for p in payments),
        "refunds": len(money.get("refunds") or []),
        "callbacks applied": sum(i["status"] == "PROCESSED" for i in money.get("inbox") or []),
        **_percentiles("configured delay, s", (_time(p["resolves_at"]) - _time(p["created_at"]) for p in payments if p["resolves_at"])),
        **_percentiles("payment deadline, s", (_time(a["payment_deadline"]) - _time(a["created_at"])
                                               for a in attempts if a["payment_deadline"])),
    }


def _latency(attempts):
    answered = [a for a in attempts if a["status"]]
    found = metrics.spread(a["ms"] for a in answered)
    return {f"{p} ms": found[p] for p in ("p50", "p95", "p99")}


def _percentiles(name, values):
    found = metrics.spread(values)
    return {f"{name}, {p}": found[p] for p in ("p50", "p95", "p99")}


def _time(text):
    return datetime.fromisoformat(text).timestamp()
