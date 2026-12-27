"""The evidence of a small, healthy checkout run for a test to spoil."""

from unit.planted import Planted

OPENED = "2026-12-27T10:00:00Z"


def attempt(customer, route, status=200, **facts):
    return {
        "kind": "attempt", "phase": "measured", "stage": "steady", "role": "purchase", "at": 101.0, "ms": 20.0,
        "route": route, "customer": customer, "why": "first", "status": status, "code": None, "error": None,
        "ruling": "accept", "reason": "", "expected": True, "correlated": True, "reservation_id": None, "order_id": None,
    } | facts


def journey(customer, outcome, reservation, order):
    return {"kind": "journey", "role": "purchase", "customer": customer, "outcome": outcome, "code": "",
            "reservation_id": reservation, "order_id": order, "confirmation_s": 2.1 if outcome == "confirmed" else None}


class PlantedPurchase(Planted):
    """c1 bought a unit. c2's payment was declined and c2 gave the unit back."""

    def __init__(self):
        super().__init__()
        self.settings = {"run_id": "r", "scenario": "checkout", "variant": None, "users": 2, "stock": 10,
                         "duration_s": 10, "target": "local", "operator": {"payment_profile": "mixed"}}
        self.fixture = {"customers": ["c1", "c2"], "pairs": [
            {"role": "purchase", "store_id": "s", "product_id": "p", "stock": 10, "qty": 1, "is_flash_sale": False}]}
        self.records = [
            {"kind": "window", "opened_at": 100.0, "seconds": 10.0},
            {"kind": "stage", "name": "steady", "measured": True, "target": 2, "from": 100.0, "plateau_from": 100.0,
             "to": 110.0, "reached_at": 100.2, "users_at_end": 2},
            {"kind": "fact", "name": "unfinished_journeys", "value": 0},
            attempt("c1", "POST /api/cart/reserve", reservation_id="r1", phase="preparation"),
            attempt("c1", "POST /api/checkout", order_id="o1", of="r1"),
            attempt("c1", "GET /api/orders/{id}"),
            journey("c1", "confirmed", "r1", "o1"),
            attempt("c2", "POST /api/cart/reserve", reservation_id="r2", phase="preparation"),
            attempt("c2", "POST /api/checkout", order_id="o2", of="r2"),
            attempt("c2", "DELETE /api/cart/reservations/{id}", status=204, releases="r2"),
            journey("c2", "payment_failed", "r2", "o2"),
        ]
        row = {"store_id": "s", "product_id": "p"}
        self.opening = {"inventory": {"taken_at": OPENED, "pairs": [row | {
            "live_units": 0, "confirmed_units": 0, "reservations": [],
            "stock": {"total_stocked": 10, "available": 10, "reserved": 0, "sold": 0, "version": 1}}]}}
        self.closing = {
            "inventory": {"taken_at": "2026-12-27T10:02:00Z", "pairs": [row | {
                "live_units": 0, "confirmed_units": 1,
                "stock": {"total_stocked": 10, "available": 9, "reserved": 0, "sold": 1, "version": 5},
                "reservations": [_held("r1", "c1", "CONFIRMED", "o1"), _held("r2", "c2", "RELEASED", "o2")]}]},
            "checkout": {
                "taken_at": "2026-12-27T10:02:00Z",
                "orders": [_order("o1", "c1", "r1", "CONFIRMED", "a1"), _order("o2", "c2", "r2", "CANCELLED", None)],
                "attempts": [_attempt("a1", "o1", "r1", "pay1", "SUCCEEDED"), _attempt("a2", "o2", "r2", "pay2", "FAILED")],
                "payments": [_payment("pay1", "a1", "o1", "SUCCEEDED"), _payment("pay2", "a2", "o2", "FAILED")],
                "refunds": [],
                "inbox": [_callback("pay1", "a1", "o1", "payment.succeeded"), _callback("pay2", "a2", "o2", "payment.failed")],
                "events": [{"order_id": o, "event_type": t} for o, t in (
                    ("o1", "OrderCreated"), ("o1", "OrderConfirmed"), ("o2", "OrderCreated"), ("o2", "PaymentFailed"))],
            },
        }

    @property
    def money(self):
        return self.closing["checkout"]

    @property
    def stock(self):
        return self.closing["inventory"]["pairs"][0]


def _held(id, customer, status, order):
    return {"id": id, "user_id": customer, "qty": 1, "status": status, "created_at": OPENED,
            "expires_at": "2026-12-27T10:05:00Z", "order_id": order}


def _order(id, customer, reservation, status, fulfilling):
    return {"id": id, "user_id": customer, "reservation_id": reservation, "status": status,
            "current_attempt_id": fulfilling, "fulfilling_attempt_id": fulfilling, "store_id": "s", "product_id": "p",
            "qty": 1, "amount": 100, "created_at": "2026-12-27T10:00:01Z",
            "confirmed_at": "2026-12-27T10:00:03Z" if fulfilling else None}


def _attempt(id, order, reservation, payment, status):
    return {"id": id, "order_id": order, "reservation_id": reservation, "attempt_number": 1, "payment_id": payment,
            "payment_status": status, "refund_status": "NONE", "amount": 100,
            "payment_deadline": "2026-12-27T10:10:01Z", "created_at": "2026-12-27T10:00:01Z"}


def _payment(id, attempt, order, status):
    return {"payment_id": id, "payment_attempt_id": attempt, "order_id": order, "amount": 100, "scenario": "success" if status == "SUCCEEDED" else "failure",
            "status": status, "created_at": "2026-12-27T10:00:01Z", "resolves_at": "2026-12-27T10:00:02Z"}


def _callback(payment, attempt, order, type):
    return {"event_id": f"evt-{payment}-{type}", "event_type": type, "order_id": order, "payment_attempt_id": attempt,
            "payment_id": payment, "status": "PROCESSED"}
