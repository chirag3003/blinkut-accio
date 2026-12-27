"""Planted-evidence gate tests, cohort renewal, identity invariance and growth/backlog for soak."""

import base64
import json
import tempfile
import unittest
from copy import deepcopy
from pathlib import Path

from common import report, settings
from common.evidence import Evidence
from common.verdict import Verdict

PASSED, FAILED, INCONCLUSIVE = Verdict.PASSED, Verdict.FAILED, Verdict.INCONCLUSIVE
T0, T1, EXP = "2026-12-27T10:00:00Z", "2026-12-27T10:02:00Z", "2026-12-27T10:07:00Z"


def pair_audit(store, product, stock, reservations=None, version=1):
    reservations = reservations or []
    live = sum(r["qty"] for r in reservations if r["status"] in ("ACTIVE", "PAYMENT_PENDING"))
    sold = sum(r["qty"] for r in reservations if r["status"] == "CONFIRMED")
    return {
        "store_id": store, "product_id": product, "live_units": live, "confirmed_units": sold,
        "stock": {"total_stocked": stock, "available": stock - live - sold, "reserved": live, "sold": sold, "version": version},
        "reservations": reservations,
    }


def res_row(rid, customer, status="RELEASED", order_id=None):
    return {"id": rid, "user_id": customer, "qty": 1, "status": status, "created_at": T0, "expires_at": EXP, "order_id": order_id}


def attempt(stage, route, role, customer, *, at=100.0, ms=20.0, status=200, code=None, ruling="accept",
            reservation=None, releases=None, checkout_flow=None, order_id=None, phase="measured", correlated=True):
    rec = {
        "kind": "attempt", "phase": phase, "stage": stage, "role": role, "at": at, "ms": ms,
        "route": route, "customer": customer, "why": "first", "status": status, "code": code,
        "error": None if status else "timeout", "ruling": ruling, "reason": "",
        "expected": ruling in ("accept", "shortage", "wait"), "correlated": correlated,
        "reservation_id": reservation,
    }
    if releases:
        rec["releases"] = releases
    if checkout_flow:
        rec["checkout_flow"] = checkout_flow
    if order_id:
        rec["order_id"] = order_id
    return rec


class PlantedSoak:
    def __init__(self):
        self.settings = {"run_id": "soak1", "scenario": "soak", "profile": "small", "users": 50,
                         "duration_s": 120, "target": "local", "workers": 1}
        self.fixture = {
            "customers": ["b1", "c1", "o1"],
            "pairs": [
                {"role": "browse", "store_id": "sb", "product_id": "pb", "stock": 10, "qty": 1, "is_flash_sale": False},
                {"role": "cycle", "store_id": "sc", "product_id": "pc", "stock": 100, "qty": 1, "is_flash_sale": False},
                {"role": "checkout", "store_id": "so", "product_id": "po", "stock": 150, "qty": 1, "is_flash_sale": False},
            ],
        }
        self.records = [
            {"kind": "stage", "name": "warmup", "measured": False, "target": 50, "from": 88.0, "plateau_from": 100.0, "to": 100.0, "reached_at": 99.0, "users_at_end": 50},
            {"kind": "stage", "name": "steady", "measured": True, "target": 50, "from": 100.0, "plateau_from": 100.0, "to": 220.0, "reached_at": 100.0, "users_at_end": 50},
            {"kind": "fact", "name": "soak_sample", "value": {"at": 105.0, "elapsed_s": 5.0, "active_users": 50, "in_flight_orders": 1, "active_cohort": 0, "rss_mb": 42.0}},
            {"kind": "fact", "name": "soak_sample", "value": {"at": 165.0, "elapsed_s": 65.0, "active_users": 50, "in_flight_orders": 2, "active_cohort": 1, "rss_mb": 44.5}},
            {"kind": "fact", "name": "soak_sample", "value": {"at": 215.0, "elapsed_s": 115.0, "active_users": 50, "in_flight_orders": 0, "active_cohort": 1, "rss_mb": 45.0}},
            {"kind": "fact", "name": "cohort_renewal", "value": {"cohort": 1, "at": 160.0, "customers": 50, "expires_at": 1060.0, "remaining_before_s": 820.0}},
            # Browse
            attempt("steady", "GET /api/stores/{storeId}/products", "browse", "b1", at=110.0, ms=12.0),
            attempt("steady", "GET /api/stores/{storeId}/products", "browse", "b1", at=200.0, ms=18.0),
            # Reserve/cancel cycle (cohort 0 and renewed cohort 1)
            attempt("steady", "POST /api/cart/reserve", "cycle", "c1", at=115.0, ms=20.0, reservation="rc1"),
            attempt("steady", "DELETE /api/cart/reservations/{id}", "cycle", "c1", at=115.1, ms=10.0, status=204, releases="rc1"),
            attempt("steady", "POST /api/cart/reserve", "cycle", "c1-new", at=180.0, ms=22.0, reservation="rc2"),
            attempt("steady", "DELETE /api/cart/reservations/{id}", "cycle", "c1-new", at=180.1, ms=11.0, status=204, releases="rc2"),
            # Bounded checkout cohort: order spans cohort renewal at 160.0 without switching identity!
            attempt("steady", "POST /api/cart/reserve", "checkout", "o1", at=158.0, ms=25.0, reservation="ro1", checkout_flow="flow-1"),
            attempt("steady", "POST /api/checkout", "checkout", "o1", at=159.0, ms=40.0, checkout_flow="flow-1"),
            attempt("steady", "GET /api/orders/{id}", "checkout", "o1", at=161.5, ms=15.0, checkout_flow="flow-1", order_id="ord-1"),
            {"kind": "journey", "role": "checkout", "customer": "o1", "outcome": "confirmed", "reservation_id": "ro1",
             "order_id": "ord-1", "checkout_flow": "flow-1", "cohort": 0, "confirmation_s": 2.5, "waited_s": 0.025},
            {"kind": "window", "opened_at": 100.0, "seconds": 120.0},
            {"kind": "fact", "name": "unfinished_journeys", "value": 0},
        ]
        self.opening = {"inventory": {"taken_at": T0, "pairs": [
            pair_audit("sb", "pb", 10), pair_audit("sc", "pc", 100), pair_audit("so", "po", 150),
        ]}}
        self.closing = {"inventory": {"taken_at": T1, "pairs": [
            pair_audit("sb", "pb", 10),
            pair_audit("sc", "pc", 100, [res_row("rc1", "c1"), res_row("rc2", "c1-new")], version=5),
            pair_audit("so", "po", 150, [res_row("ro1", "o1", "CONFIRMED", order_id="ord-1")], version=3),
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


class SoakVerdictTests(unittest.TestCase):
    def setUp(self):
        self.run = PlantedSoak()

    def judge(self, expected, *because):
        with tempfile.TemporaryDirectory() as directory:
            self.run.write(directory)
            verdict, summary = report.evaluate(directory)
            from scenarios.soak import gates
            analysis = gates.analyze(Evidence(directory))
            figs = gates.figures(Evidence(directory))
        broken = [c for c in summary["checks"] if c["result"] != "passed"]
        self.assertEqual(verdict, expected, broken)
        for reason in because:
            self.assertTrue(any(reason in c["check"] for c in broken), (reason, broken))
        return summary, analysis, figs

    def test_profiles_match_flow_10(self):
        for profile, users, duration in (("small", 50, 120), ("standard", 500, 600), ("stress", 1000, 1800)):
            run, = settings.resolve({"scenario": "soak", "profile": profile, "host": "http://127.0.0.1:8080"})
            self.assertEqual((run["users"], run["duration_s"]), (users, duration))

    def test_token_expiry_and_rotation_schedule(self):
        from scenarios import soak
        payload = base64.urlsafe_b64encode(json.dumps({"iat": 1000, "exp": 1900}).encode()).rstrip(b"=").decode()
        jwt = f"eyJhbGciOiJSUzI1NiJ9.{payload}.sig"
        exp, ttl = soak.token_lifetime(jwt, now=1000.0)
        self.assertEqual((exp, ttl), (1900.0, 900.0))

        # 30-min soak with 15-min TTL rotates every 10 min (600 s).
        rotate_30m, min_rem_30m = soak.rotation_schedule(900.0, 1800)
        self.assertEqual(rotate_30m, 600.0)
        self.assertGreater(min_rem_30m, 0)
        self.assertLess(rotate_30m, 900.0)

        # 2-min small soak with 15-min TTL rotates at 60 s so renewal is exercised.
        rotate_2m, _ = soak.rotation_schedule(900.0, 120)
        self.assertEqual(rotate_2m, 60.0)

    def test_healthy_soak_passes_and_reports_growth_backlog_and_renewals(self):
        _, analysis, figs = self.judge(PASSED)
        self.assertEqual(analysis["cohorts"]["renewals"], 1)
        self.assertEqual(analysis["cohorts"]["mid_order_identity_switches"], 0)
        self.assertAlmostEqual(analysis["growth"]["rss_growth_mb"], 3.0)
        self.assertEqual(analysis["backlog"]["max_in_flight_orders"], 2)
        self.assertEqual(analysis["backlog"]["confirmed_orders"], 1)
        self.assertIn("Cohort renewal and identity", figs)
        self.assertIn("Growth and backlog over time", figs)

    def test_payment_failed_under_mixed_profile_still_passes(self):
        self.run.records.extend([
            attempt("steady", "POST /api/cart/reserve", "checkout", "o1", at=170.0, reservation="ro2", checkout_flow="flow-2"),
            attempt("steady", "POST /api/checkout", "checkout", "o1", at=171.0, checkout_flow="flow-2"),
            attempt("steady", "GET /api/orders/{id}", "checkout", "o1", at=173.0, checkout_flow="flow-2", order_id="ord-2"),
            attempt("steady", "DELETE /api/cart/reservations/{id}", "checkout", "o1", at=173.5, status=204, releases="ro2", checkout_flow="flow-2"),
            {"kind": "journey", "role": "checkout", "customer": "o1", "outcome": "payment_failed", "reservation_id": "ro2",
             "order_id": "ord-2", "checkout_flow": "flow-2", "cohort": 0, "waited_s": 0.02},
        ])
        self.run.closing["inventory"]["pairs"][2]["reservations"].append(res_row("ro2", "o1", "RELEASED"))
        self.run.closing["inventory"]["pairs"][2]["stock"]["version"] = 5
        self.judge(PASSED)

    # Planted bad / missing evidence for every gate.

    def test_identity_switched_mid_order_fails(self):
        # Poll used a different customer identity than checkout!
        for r in self.run.records:
            if r.get("route") == "GET /api/orders/{id}":
                r["customer"] = "o1-new"
        self.judge(FAILED, "identity never changed during an order")

    def test_renewal_after_token_expiry_fails(self):
        for r in self.run.records:
            if r.get("name") == "cohort_renewal":
                r["value"]["remaining_before_s"] = -5.0
        self.judge(FAILED, "renewed before token expiry")

    def test_unauthorized_401_fails(self):
        self.run.records.append(attempt("steady", "POST /api/cart/reserve", "cycle", "c1", at=190.0, status=401, code="UNAUTHORIZED", ruling="broken"))
        self.judge(FAILED, "401", "keeps the contract")

    def test_missing_cohort_renewal_is_inconclusive(self):
        self.run.records = [r for r in self.run.records if r.get("name") != "cohort_renewal"]
        self.judge(INCONCLUSIVE, "cohort renewed")

    def test_missing_growth_samples_is_inconclusive(self):
        self.run.records = [r for r in self.run.records if r.get("name") != "soak_sample"]
        self.judge(INCONCLUSIVE, "growth and backlog sampled")

    def test_unconfirmed_order_is_inconclusive(self):
        self.run.records.append(
            {"kind": "journey", "role": "checkout", "customer": "o1", "outcome": "unconfirmed", "reservation_id": "ro1", "order_id": "ord-1"},
        )
        self.judge(INCONCLUSIVE, "every checkout order decided")

    def test_duplicate_confirmed_order_fails(self):
        self.run.records.append(
            {"kind": "journey", "role": "checkout", "customer": "o1", "outcome": "confirmed", "reservation_id": "ro1", "order_id": "ord-1"},
        )
        self.judge(FAILED, "one order per confirmed")

    def test_missing_warmup_stage_is_inconclusive(self):
        self.run.records = [r for r in self.run.records if not (r.get("kind") == "stage" and r.get("name") == "warmup")]
        self.judge(INCONCLUSIVE, "warmup stage")

    def test_missing_audit_is_inconclusive(self):
        self.run.closing = None
        self.judge(INCONCLUSIVE, "closing audit")

    def test_stock_invariant_violation_fails(self):
        self.run.closing["inventory"]["pairs"][1]["stock"]["available"] = 50
        self.judge(FAILED, "stock invariants")

    def test_missed_performance_target_does_not_fail_correctness(self):
        for r in self.run.records:
            if r.get("route") == "POST /api/checkout":
                r["ms"] = 1500.0
        _, analysis, _ = self.judge(PASSED)
        self.assertIn("checkout_p95_ms", {t["name"] for t in analysis["targets"]["missed"]})


if __name__ == "__main__":
    unittest.main()
