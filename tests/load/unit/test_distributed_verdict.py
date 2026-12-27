"""Planted-evidence gate tests and profile checks for distributed."""

import json
import tempfile
import unittest
from copy import deepcopy
from pathlib import Path

from common import report, settings
from common.evidence import Evidence
from common.verdict import Verdict

PASSED, FAILED, INCONCLUSIVE = Verdict.PASSED, Verdict.FAILED, Verdict.INCONCLUSIVE
T0, T1, EXP = "2026-12-27T10:00:00Z", "2026-12-27T10:01:00Z", "2026-12-27T10:06:00Z"


def pair_audit(store, product, stock=20, reservations=None, version=1):
    reservations = reservations or []
    live = sum(r["qty"] for r in reservations if r["status"] in ("ACTIVE", "PAYMENT_PENDING"))
    sold = sum(r["qty"] for r in reservations if r["status"] == "CONFIRMED")
    return {
        "store_id": store, "product_id": product, "live_units": live, "confirmed_units": sold,
        "stock": {"total_stocked": stock, "available": stock - live - sold, "reserved": live, "sold": sold, "version": version},
        "reservations": reservations,
    }


def res_row(rid, customer, status="RELEASED"):
    return {"id": rid, "user_id": customer, "qty": 1, "status": status, "created_at": T0, "expires_at": EXP, "order_id": None}


def attempt(stage, route, role, customer, *, at=100.0, ms=15.0, status=200, code=None, ruling="accept",
            reservation=None, releases=None, correlated=True):
    rec = {
        "kind": "attempt", "phase": "measured", "stage": stage, "role": role, "at": at, "ms": ms,
        "route": route, "customer": customer, "why": "first", "status": status, "code": code,
        "error": None if status else "timeout", "ruling": ruling, "reason": "",
        "expected": ruling in ("accept", "shortage", "wait"), "correlated": correlated,
        "reservation_id": reservation,
    }
    if releases:
        rec["releases"] = releases
    return rec


class PlantedDistributed:
    def __init__(self):
        self.settings = {"run_id": "dist1", "scenario": "distributed", "profile": "small", "users": 100,
                         "duration_s": 30, "target": "local", "workers": 1}
        self.fixture = {
            "customers": ["c1", "c2"],
            "pairs": [
                {"role": "pair-0", "store_id": "s0", "product_id": "p0", "stock": 20, "qty": 1, "is_flash_sale": False},
                {"role": "pair-1", "store_id": "s1", "product_id": "p1", "stock": 20, "qty": 1, "is_flash_sale": False},
            ],
        }
        self.records = [
            {"kind": "stage", "name": "10%", "measured": True, "target": 10, "from": 100.0, "plateau_from": 102.0, "to": 107.5, "reached_at": 101.5, "users_at_end": 10},
            {"kind": "stage", "name": "25%", "measured": True, "target": 25, "from": 107.5, "plateau_from": 109.5, "to": 115.0, "reached_at": 109.0, "users_at_end": 25},
            {"kind": "stage", "name": "50%", "measured": True, "target": 50, "from": 115.0, "plateau_from": 117.0, "to": 122.5, "reached_at": 116.5, "users_at_end": 50},
            {"kind": "stage", "name": "100%", "measured": True, "target": 100, "from": 122.5, "plateau_from": 124.5, "to": 130.0, "reached_at": 124.0, "users_at_end": 100},
            attempt("10%", "POST /api/cart/reserve", "pair-0", "c1", at=103.0, ms=20.0, reservation="r1"),
            attempt("10%", "GET /api/cart", "pair-0", "c1", at=103.1, ms=10.0),
            attempt("10%", "DELETE /api/cart/reservations/{id}", "pair-0", "c1", at=103.2, ms=12.0, status=204, releases="r1"),
            {"kind": "journey", "role": "pair-0", "customer": "c1", "outcome": "released", "reservation_id": "r1", "waited_s": 0.02},
            attempt("100%", "POST /api/cart/reserve", "pair-1", "c2", at=125.0, ms=25.0, reservation="r2"),
            attempt("100%", "GET /api/cart", "pair-1", "c2", at=125.1, ms=11.0),
            attempt("100%", "DELETE /api/cart/reservations/{id}", "pair-1", "c2", at=125.2, ms=14.0, status=204, releases="r2"),
            {"kind": "journey", "role": "pair-1", "customer": "c2", "outcome": "released", "reservation_id": "r2", "waited_s": 0.025},
            {"kind": "window", "opened_at": 100.0, "seconds": 30.0},
            {"kind": "fact", "name": "unfinished_journeys", "value": 0},
        ]
        self.opening = {"inventory": {"taken_at": T0, "pairs": [pair_audit("s0", "p0"), pair_audit("s1", "p1")]}}
        self.closing = {"inventory": {"taken_at": T1, "pairs": [
            pair_audit("s0", "p0", reservations=[res_row("r1", "c1")], version=3),
            pair_audit("s1", "p1", reservations=[res_row("r2", "c2")], version=3),
        ]}}
        self.generator = {"exit_code": 0}
        self.ended = True

    def write(self, directory):
        root = Path(directory)
        recs = deepcopy(self.records)
        if self.ended:
            recs.append({"kind": "end", "records": len(recs)})
        (root / "shard-local.jsonl").write_text("".join(json.dumps(r) + "\n" for r in recs))
        for name, value in {"settings": self.settings, "fixture": self.fixture, "generator": self.generator,
                            "audit-opening": self.opening, "audit-closing": self.closing}.items():
            if value is not None:
                (root / f"{name}.json").write_text(json.dumps(value))


class DistributedVerdictTests(unittest.TestCase):
    def setUp(self):
        self.run = PlantedDistributed()

    def judge(self, expected, *because):
        with tempfile.TemporaryDirectory() as directory:
            self.run.write(directory)
            verdict, summary = report.evaluate(directory)
            from scenarios.distributed import gates
            analysis = gates.analyze(Evidence(directory))
            figs = gates.figures(Evidence(directory))
        broken = [c for c in summary["checks"] if c["result"] != "passed"]
        self.assertEqual(verdict, expected, broken)
        for reason in because:
            self.assertTrue(any(reason in c["check"] for c in broken), (reason, broken))
        return summary, analysis, figs

    def test_profiles_match_flow_10(self):
        for profile, users, duration in (("small", 100, 30), ("standard", 1000, 180), ("stress", 5000, 300)):
            run, = settings.resolve({"scenario": "distributed", "profile": profile, "host": "http://127.0.0.1:8080"})
            self.assertEqual((run["users"], run["duration_s"]), (users, duration))

    def test_healthy_distributed_run_passes_and_reports_cancellations_separately(self):
        _, analysis, figs = self.judge(PASSED)
        self.assertEqual(analysis["traffic"]["reserve"]["attempts"], 2)
        self.assertEqual(analysis["traffic"]["verify"]["attempts"], 2)
        self.assertEqual(analysis["traffic"]["cancel"]["attempts"], 2)
        self.assertEqual(analysis["pair_spread"]["active_pairs"], 2)
        self.assertIn("Reservation vs cancellation traffic", figs)
        self.assertIn("Pair spread", figs)

    def test_missed_reservation_p95_target_does_not_fail_correctness(self):
        for r in self.run.records:
            if r.get("route") == "POST /api/cart/reserve":
                r["ms"] = 800.0
        _, analysis, _ = self.judge(PASSED)
        self.assertIn("reservation_p95_ms", {t["name"] for t in analysis["targets"]["missed"]})

    # Planted bad / missing evidence for every gate.

    def test_single_pair_fixture_is_inconclusive(self):
        self.run.fixture["pairs"].pop()
        self.run.records = [r for r in self.run.records if r.get("role") != "pair-1"]
        self.run.opening["inventory"]["pairs"].pop()
        self.run.closing["inventory"]["pairs"].pop()
        self.judge(INCONCLUSIVE, "multiple store/product pairs")

    def test_unbalanced_spread_missing_pair_is_inconclusive(self):
        self.run.records = [r for r in self.run.records if r.get("role") != "pair-1"]
        self.run.closing["inventory"]["pairs"][1]["reservations"].clear()
        self.run.closing["inventory"]["pairs"][1]["stock"]["version"] = 1
        self.judge(INCONCLUSIVE, "spread across all pairs")

    def test_missing_cancellations_is_inconclusive(self):
        self.run.records = [r for r in self.run.records if r.get("route") != "DELETE /api/cart/reservations/{id}"]
        self.judge(INCONCLUSIVE, "cancellations ran")

    def test_failed_cancellations_fails(self):
        for r in self.run.records:
            if r.get("route") == "DELETE /api/cart/reservations/{id}":
                r["status"], r["ruling"] = 503, "replay"
        self.judge(FAILED, "cancellations succeeded")

    def test_cancelled_reservation_left_active_fails(self):
        self.run.closing["inventory"]["pairs"][0]["reservations"][0]["status"] = "ACTIVE"
        self.run.closing["inventory"]["pairs"][0]["live_units"] = 1
        self.run.closing["inventory"]["pairs"][0]["stock"] |= {"available": 19, "reserved": 1, "version": 2}
        self.judge(FAILED, "released reservations stayed released")

    def test_stock_oversell_on_one_pair_fails(self):
        p0 = self.run.closing["inventory"]["pairs"][0]
        p0["live_units"] = 21
        p0["stock"] |= {"available": -1, "reserved": 21}
        self.judge(FAILED, "no excess in the database", "stock invariants")

    def test_missing_audit_is_inconclusive(self):
        self.run.closing = None
        self.judge(INCONCLUSIVE, "closing audit")

    def test_missing_stage_is_inconclusive(self):
        self.run.records = [r for r in self.run.records if not (r.get("kind") == "stage" and r.get("name") == "50%")]
        self.judge(INCONCLUSIVE, "expected stages")

    def test_unexpected_conflict_fails(self):
        self.run.records.append(attempt("100%", "POST /api/cart/reserve", "pair-0", "c1", status=409, code="RESERVATION_CONFLICT", ruling="conflict"))
        self.judge(FAILED, "no unexpected conflicts")

    def test_missing_correlation_id_fails(self):
        self.run.records[4]["correlated"] = False
        self.judge(FAILED, "correlation ID")


if __name__ == "__main__":
    unittest.main()
