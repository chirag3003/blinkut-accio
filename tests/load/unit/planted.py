"""Writes the evidence of a small, healthy hot product run for a test to spoil."""

import json
from copy import deepcopy
from pathlib import Path

CUSTOMERS = ["c1", "c2", "c3", "c4"]
TAKEN, EXPIRES = "2026-12-27T10:01:00Z", "2026-12-27T10:05:00.123456Z"


def attempt(customer, status, *, role="contest", why="first", code=None, reservation=None, ruling=None, at=100.0):
    ruling = ruling or {200: "accept", 409: "shortage", 429: "wait"}.get(status, "replay")
    return {
        "kind": "attempt", "phase": "measured" if role == "contest" else "after", "stage": "contest", "role": role,
        "at": at, "ms": 20.0, "route": "POST /api/cart/reserve", "customer": customer, "why": why, "status": status,
        "code": code, "error": None if status else "timeout", "ruling": ruling, "reason": "",
        "expected": ruling in ("accept", "shortage", "wait"), "correlated": True, "reservation_id": reservation,
        "opening": True,
    }


def journey(customer, outcome, reservation=None, role="contest"):
    return {"kind": "journey", "role": role, "customer": customer, "outcome": outcome, "code": "",
            "reservation_id": reservation, "waited_s": 0.02}


def reservation(id, customer, status="ACTIVE"):
    return {"id": id, "user_id": customer, "qty": 1, "status": status, "created_at": TAKEN, "expires_at": EXPIRES, "order_id": None}


def audited(product, total, held, version, taken=TAKEN):
    units = len(held)
    return {
        "store_id": "s", "product_id": product, "live_units": units, "confirmed_units": 0, "reservations": held,
        "stock": {"total_stocked": total, "available": total - units, "reserved": units, "sold": 0, "version": version},
    }


class Planted:
    """c1 and c2 got the two units, c3 and c4 were refused. k replayed a keyed request."""

    def __init__(self):
        self.settings = {"run_id": "r", "scenario": "hot-sku", "variant": "ordinary", "users": 4, "stock": 2, "target": "local"}
        self.fixture = {"customers": list(CUSTOMERS), "pairs": [
            {"role": "contest", "store_id": "s", "product_id": "p", "stock": 2, "qty": 1, "is_flash_sale": False},
            {"role": "idempotency", "store_id": "s", "product_id": "q", "stock": 2, "qty": 1, "is_flash_sale": False},
        ]}
        self.records = [
            {"kind": "barrier", "expected": 4, "ready": 4, "opened": True, "at": 100.0},
            {"kind": "window", "opened_at": 100.0, "closed_at": 101.0},
            attempt("c1", 200, reservation="r1"), journey("c1", "ok", "r1"),
            attempt("c2", 200, reservation="r2", at=100.004), journey("c2", "ok", "r2"),
            attempt("c3", 409, code="INSUFFICIENT_STOCK"), journey("c3", "sold_out"),
            attempt("c4", 409, code="INSUFFICIENT_STOCK"), journey("c4", "sold_out"),
            attempt("k", 200, reservation="i1", role="idempotency"), journey("k", "ok", "i1", role="idempotency"),
            attempt("k", 200, reservation="i1", role="idempotency"), journey("k", "ok", "i1", role="idempotency"),
        ]
        self.opening = {"inventory": {"taken_at": "2026-12-27T10:00:00Z", "pairs": [audited("p", 2, [], 1), audited("q", 2, [], 1)]}}
        self.closing = {"inventory": {"taken_at": TAKEN, "pairs": [
            audited("p", 2, [reservation("r1", "c1"), reservation("r2", "c2")], 3),
            audited("q", 2, [reservation("i1", "k")], 2)]}}
        self.generator = {"exit_code": 0}
        self.ended = True

    @property
    def contest(self):
        return self.closing["inventory"]["pairs"][0]

    def find(self, kind, customer):
        return next(r for r in self.records if r["kind"] == kind and r["customer"] == customer)

    def replace(self, customer, *records):
        self.records = [r for r in self.records if r.get("customer") != customer] + list(records)

    def write(self, directory):
        directory = Path(directory)
        records = deepcopy(self.records)
        if self.ended:
            records.append({"kind": "end", "records": len(records)})
        (directory / "shard-local.jsonl").write_text("".join(json.dumps(r) + "\n" for r in records))
        for name, value in {"settings": self.settings, "fixture": self.fixture, "generator": self.generator,
                            "audit-opening": self.opening, "audit-closing": self.closing}.items():
            if value is not None:
                (directory / f"{name}.json").write_text(json.dumps(value))
