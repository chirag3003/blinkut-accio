"""Tests for stock.audit_flow (releases, expiry, sales, intentional restocks and non-fresh openings)."""

import json
import tempfile
import unittest
from pathlib import Path

from common import stock
from common.evidence import Evidence
from common.verdict import Checks, Verdict

PASSED, FAILED, INCONCLUSIVE = Verdict.PASSED, Verdict.FAILED, Verdict.INCONCLUSIVE
T0 = "2026-12-27T10:00:00Z"
T1 = "2026-12-27T10:02:00Z"
EXP = "2026-12-27T10:07:00Z"


def pair_row(store="s", product="p", total=2, available=2, reserved=0, sold=0, version=1, reservations=None):
    reservations = reservations or []
    live = sum(r["qty"] for r in reservations if r["status"] in ("ACTIVE", "PAYMENT_PENDING"))
    confirmed = sum(r["qty"] for r in reservations if r["status"] == "CONFIRMED")
    return {
        "store_id": store, "product_id": product, "live_units": live, "confirmed_units": confirmed,
        "stock": {"total_stocked": total, "available": available, "reserved": reserved, "sold": sold, "version": version},
        "reservations": reservations,
    }


def res(rid, customer, status="RELEASED", qty=1, order_id=None):
    return {"id": rid, "user_id": customer, "qty": qty, "status": status, "created_at": T0, "expires_at": EXP, "order_id": order_id}


def reserve_attempt(customer, rid, *, role="cycle", status=200, ruling="accept", why="first"):
    return {
        "kind": "attempt", "phase": "measured", "stage": "100%", "role": role, "at": 100.0, "ms": 10.0,
        "route": "POST /api/cart/reserve", "customer": customer, "why": why, "status": status, "code": None,
        "error": None if status else "timeout", "ruling": ruling, "reason": "", "expected": ruling == "accept",
        "correlated": True, "reservation_id": rid if ruling == "accept" else None,
    }


def cancel_attempt(customer, rid, *, role="cycle", status=204, ruling="accept"):
    return {
        "kind": "attempt", "phase": "measured", "stage": "100%", "role": role, "at": 101.0, "ms": 8.0,
        "route": "DELETE /api/cart/reservations/{id}", "customer": customer, "why": "first", "status": status,
        "code": None, "error": None, "ruling": ruling, "reason": "", "expected": ruling == "accept",
        "correlated": True, "reservation_id": None, "releases": rid,
    }


class FlowFixture:
    """Two units of stock cycled through releases, expiry and a confirmed order (4*2 = 8 movements -> version 9)."""

    def __init__(self, *, stock_units=2):
        self.fixture = {
            "customers": ["c1", "c2", "c3"],
            "pairs": [{"role": "cycle", "store_id": "s", "product_id": "p", "stock": stock_units, "qty": 1, "is_flash_sale": False}],
        }
        # 4 cumulative historical reservations on 2 units of stock: 2 released, 1 expired, 1 confirmed.
        self.records = [
            reserve_attempt("c1", "r1"), cancel_attempt("c1", "r1"),
            reserve_attempt("c2", "r2"), cancel_attempt("c2", "r2"),
            reserve_attempt("c3", "r3"),
            reserve_attempt("c1", "r4"),
            {"kind": "journey", "role": "cycle", "customer": "c1", "outcome": "confirmed", "reservation_id": "r4", "order_id": "o4"},
        ]
        self.opening = {"inventory": {"taken_at": T0, "pairs": [pair_row(total=stock_units, available=stock_units, version=1)]}}
        self.closing = {"inventory": {"taken_at": T1, "pairs": [pair_row(
            total=stock_units, available=1, reserved=0, sold=1, version=9,
            reservations=[
                res("r1", "c1", "RELEASED"),
                res("r2", "c2", "RELEASED"),
                res("r3", "c3", "EXPIRED"),
                res("r4", "c1", "CONFIRMED", order_id="o4"),
            ],
        )]}}

    def evaluate(self, *, fresh=True, restocked=0):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "settings.json").write_text(json.dumps({"run_id": "r", "workers": 1}))
            (root / "fixture.json").write_text(json.dumps(self.fixture))
            (root / "generator.json").write_text(json.dumps({"exit_code": 0}))
            if self.opening is not None:
                (root / "audit-opening.json").write_text(json.dumps(self.opening))
            if self.closing is not None:
                (root / "audit-closing.json").write_text(json.dumps(self.closing))
            recs = [*self.records, {"kind": "end", "records": len(self.records)}]
            (root / "shard-local.jsonl").write_text("".join(json.dumps(r) + "\n" for r in recs))
            checks = Checks()
            facts = stock.audit_flow(checks, Evidence(root), "cycle", fresh=fresh, restocked=restocked)
            return checks, facts


class StockFlowAuditTests(unittest.TestCase):
    def check(self, fixture, expected, *because, fresh=True, restocked=0):
        checks, facts = fixture.evaluate(fresh=fresh, restocked=restocked)
        broken = [(n, str(v), d) for n, v, d in checks.found if v != PASSED]
        self.assertEqual(checks.verdict, expected, broken)
        for reason in because:
            self.assertTrue(any(reason in name for name, _, _ in broken), (reason, broken))
        return facts

    def test_releases_expiry_and_sales_exceeding_opening_stock_pass(self):
        facts = self.check(FlowFixture(), PASSED)
        self.assertEqual((facts["client_excess"], facts["database_excess"], facts["oversell_units"]), (0, 0, 0))
        self.assertEqual(facts["confirmed_units"], 1)

    def test_intentional_restock_is_allowed_via_argument_or_fact(self):
        f = FlowFixture()
        f.closing["inventory"]["pairs"][0]["stock"] |= {"total_stocked": 7, "available": 6, "version": 10}
        self.check(f, PASSED, restocked=5)

        f.records.append({"kind": "fact", "name": "restock", "role": "cycle", "value": 5})
        self.check(f, PASSED)

    def test_unexpected_restock_or_movement_fails(self):
        f = FlowFixture()
        f.closing["inventory"]["pairs"][0]["stock"] |= {"total_stocked": 7, "available": 6, "version": 10}
        self.check(f, FAILED, "stock invariants", "no unexpected mutation")

        f2 = FlowFixture()
        f2.closing["inventory"]["pairs"][0]["stock"]["version"] = 11  # Extra unseen mutation.
        self.check(f2, FAILED, "no unexpected mutation")

    def test_non_fresh_opening_with_initial_balance_passes(self):
        f = FlowFixture(stock_units=5)
        pre = res("r0", "c0", "CONFIRMED", order_id="o0")
        f.opening["inventory"]["pairs"][0] = pair_row(total=5, available=4, reserved=0, sold=1, version=3, reservations=[pre])
        f.closing["inventory"]["pairs"][0] = pair_row(
            total=5, available=3, reserved=0, sold=2, version=11,
            reservations=[pre, res("r1", "c1", "RELEASED"), res("r2", "c2", "RELEASED"),
                          res("r3", "c3", "EXPIRED"), res("r4", "c1", "CONFIRMED", order_id="o4")],
        )
        self.check(f, PASSED, fresh=False)
        # Same fixture fails when fresh=True (not loosened).
        self.check(f, FAILED, "opened untouched", fresh=True)

    def test_double_promised_client_excess_fails(self):
        f = FlowFixture(stock_units=2)
        f.records.extend([reserve_attempt("c2", "r5"), reserve_attempt("c3", "r6")])
        self.check(f, FAILED, "no excess told to customers")

    def test_missing_opening_or_closing_audit_is_inconclusive(self):
        f = FlowFixture()
        f.opening = None
        self.check(f, INCONCLUSIVE, "opening stock read")

        f2 = FlowFixture()
        f2.closing = None
        self.check(f2, INCONCLUSIVE, "closing audit")

    def test_missing_stock_row_fails(self):
        f = FlowFixture()
        f.closing["inventory"]["pairs"][0]["stock"] = None
        self.check(f, FAILED, "stock row exists")

    def test_database_oversell_fails(self):
        f = FlowFixture()
        pair = f.closing["inventory"]["pairs"][0]
        pair["reservations"].extend([res("r5", "c2", "ACTIVE"), res("r6", "c3", "ACTIVE")])
        pair["live_units"] = 2
        pair["stock"] |= {"available": -1, "reserved": 2, "sold": 1, "version": 11}
        facts = self.check(f, FAILED, "no excess in the database", "stock invariants")
        self.assertEqual(facts["database_excess"], 1)

    def test_broken_counter_sum_fails(self):
        f = FlowFixture()
        f.closing["inventory"]["pairs"][0]["stock"]["available"] = 2
        self.check(f, FAILED, "stock invariants")

    def test_acknowledged_reservation_missing_from_db_fails(self):
        f = FlowFixture()
        f.records.append(reserve_attempt("c2", "r-ghost"))
        self.check(f, FAILED, "match by ID")

    def test_reservation_owned_by_another_customer_fails(self):
        f = FlowFixture()
        f.closing["inventory"]["pairs"][0]["reservations"][0]["user_id"] = "c3"
        self.check(f, FAILED, "match by ID")

    def test_unacknowledged_db_reservation_without_lost_response_fails(self):
        f = FlowFixture()
        f.closing["inventory"]["pairs"][0]["reservations"].append(res("r-secret", "c2", "RELEASED"))
        f.closing["inventory"]["pairs"][0]["stock"]["version"] = 11
        self.check(f, FAILED, "every reservation was told to its customer")

    def test_unacknowledged_db_reservation_with_lost_response_is_inconclusive(self):
        f = FlowFixture()
        f.records.append(reserve_attempt("c2", None, status=0, ruling="replay"))
        f.closing["inventory"]["pairs"][0]["reservations"].append(res("r-lost", "c2", "RELEASED"))
        f.closing["inventory"]["pairs"][0]["stock"]["version"] = 11
        self.check(f, INCONCLUSIVE, "every reservation was answered")

    def test_two_concurrently_live_reservations_for_one_customer_fails(self):
        f = FlowFixture(stock_units=5)
        f.records.extend([reserve_attempt("c2", "r5"), reserve_attempt("c2", "r6")])
        pair = f.closing["inventory"]["pairs"][0]
        pair["reservations"].extend([res("r5", "c2", "ACTIVE"), res("r6", "c2", "ACTIVE")])
        pair["live_units"] = 2
        pair["stock"] |= {"available": 2, "reserved": 2, "sold": 1, "version": 11}
        self.check(f, FAILED, "one live reservation per customer")

    def test_released_reservation_still_active_fails(self):
        f = FlowFixture()
        pair = f.closing["inventory"]["pairs"][0]
        pair["reservations"][0]["status"] = "ACTIVE"
        pair["live_units"] = 1
        pair["stock"] |= {"available": 0, "reserved": 1, "sold": 1, "version": 8}
        self.check(f, FAILED, "released reservations stayed released")

    def test_confirmed_reservation_missing_or_duplicate_order_id_fails(self):
        f = FlowFixture()
        f.closing["inventory"]["pairs"][0]["reservations"][3]["order_id"] = None
        self.check(f, FAILED, "confirmed reservations match orders")

        f2 = FlowFixture(stock_units=4)
        f2.records.append(reserve_attempt("c2", "r5"))
        pair = f2.closing["inventory"]["pairs"][0]
        pair["reservations"].append(res("r5", "c2", "CONFIRMED", order_id="o4"))
        pair["confirmed_units"] = 2
        pair["stock"] |= {"available": 2, "reserved": 0, "sold": 2, "version": 11}
        self.check(f2, FAILED, "confirmed reservations match orders")

    def test_renewed_cohort_customer_not_in_initial_fixture_passes(self):
        f = FlowFixture()
        f.records.extend([reserve_attempt("c-renewed-1", "r9"), cancel_attempt("c-renewed-1", "r9")])
        f.closing["inventory"]["pairs"][0]["reservations"].append(res("r9", "c-renewed-1", "RELEASED"))
        f.closing["inventory"]["pairs"][0]["stock"]["version"] = 11
        self.check(f, PASSED)


if __name__ == "__main__":
    unittest.main()
