"""Planted-evidence gate tests, stage schedule and recovery analysis for spike."""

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


def pair_audit(store, product, stock, reservations=None, version=1):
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


def attempt(stage, route, role, customer, *, at=100.0, ms=20.0, status=200, code=None, ruling="accept",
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


class PlantedSpike:
    def __init__(self):
        self.settings = {"run_id": "spk1", "scenario": "spike", "profile": "small", "users": 200,
                         "duration_s": 60, "target": "local", "workers": 1}
        self.fixture = {
            "customers": ["b1", "f1", "f2"],
            "pairs": [
                {"role": "flash", "store_id": "sf", "product_id": "product-01", "stock": 400, "qty": 1, "is_flash_sale": True},
                {"role": "browse", "store_id": "sb", "product_id": "bp", "stock": 10, "qty": 1, "is_flash_sale": False},
            ],
        }
        self.records = [
            {"kind": "stage", "name": "baseline", "measured": True, "target": 20, "from": 100.0, "plateau_from": 100.0, "to": 112.0, "reached_at": 100.2, "users_at_end": 20},
            {"kind": "stage", "name": "spike", "measured": True, "target": 200, "from": 112.0, "plateau_from": 115.0, "to": 148.0, "reached_at": 114.8, "users_at_end": 200},
            {"kind": "stage", "name": "recovery", "measured": True, "target": 20, "from": 148.0, "plateau_from": 148.0, "to": 160.0, "reached_at": 148.2, "users_at_end": 20},
            # Independent browsing in all three stages.
            attempt("baseline", "GET /api/stores/{storeId}/products", "browse", "b1", at=105.0, ms=15.0),
            attempt("spike", "GET /api/stores/{storeId}/products", "browse", "b1", at=125.0, ms=25.0),
            attempt("recovery", "GET /api/stores/{storeId}/products", "browse", "b1", at=152.0, ms=16.0),
            # Flash demand: queued during spike, admitted, then released; slow for first 2s of recovery then recovers.
            attempt("baseline", "POST /api/cart/reserve", "flash", "f1", at=106.0, ms=20.0, reservation="r1"),
            attempt("baseline", "DELETE /api/cart/reservations/{id}", "flash", "f1", at=106.1, ms=10.0, status=204, releases="r1"),
            attempt("spike", "POST /api/cart/reserve", "flash", "f2", at=120.0, ms=30.0, status=429, code="WAITING_ROOM", ruling="wait"),
            attempt("spike", "POST /api/cart/reserve", "flash", "f2", at=121.2, ms=40.0, reservation="r2"),
            attempt("spike", "DELETE /api/cart/reservations/{id}", "flash", "f2", at=121.3, ms=12.0, status=204, releases="r2"),
            {"kind": "journey", "role": "flash", "customer": "f2", "outcome": "released", "reservation_id": "r2", "waited_s": 1.25},
            attempt("recovery", "POST /api/cart/reserve", "flash", "f1", at=148.5, ms=250.0, reservation="r3"),
            attempt("recovery", "DELETE /api/cart/reservations/{id}", "flash", "f1", at=148.6, ms=15.0, status=204, releases="r3"),
            attempt("recovery", "POST /api/cart/reserve", "flash", "f1", at=150.5, ms=22.0, reservation="r4"),
            attempt("recovery", "DELETE /api/cart/reservations/{id}", "flash", "f1", at=150.6, ms=10.0, status=204, releases="r4"),
            {"kind": "window", "opened_at": 100.0, "seconds": 60.0},
            {"kind": "fact", "name": "unfinished_journeys", "value": 0},
        ]
        self.opening = {"inventory": {"taken_at": T0, "pairs": [
            pair_audit("sf", "product-01", 400), pair_audit("sb", "bp", 10),
        ]}}
        self.closing = {"inventory": {"taken_at": T1, "pairs": [
            pair_audit("sf", "product-01", 400, [
                res_row("r1", "f1"), res_row("r2", "f2"), res_row("r3", "f1"), res_row("r4", "f1"),
            ], version=9),
            pair_audit("sb", "bp", 10),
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


class SpikeVerdictTests(unittest.TestCase):
    def setUp(self):
        self.run = PlantedSpike()

    def judge(self, expected, *because):
        with tempfile.TemporaryDirectory() as directory:
            self.run.write(directory)
            verdict, summary = report.evaluate(directory)
            from scenarios.spike import gates
            analysis = gates.analyze(Evidence(directory))
            figs = gates.figures(Evidence(directory))
        broken = [c for c in summary["checks"] if c["result"] != "passed"]
        self.assertEqual(verdict, expected, broken)
        for reason in because:
            self.assertTrue(any(reason in c["check"] for c in broken), (reason, broken))
        return summary, analysis, figs

    def test_profiles_match_flow_10(self):
        for profile, users, duration in (("small", 200, 60), ("standard", 2000, 300), ("stress", 10000, 300)):
            run, = settings.resolve({"scenario": "spike", "profile": profile, "host": "http://127.0.0.1:8080"})
            self.assertEqual((run["users"], run["duration_s"]), (users, duration))

    def test_stage_schedule_matches_flow_10(self):
        from scenarios import spike
        schedule = spike.stage_specs(200, 60)
        self.assertEqual([(s["name"], s["users"], s["seconds"], s["ramp_s"]) for s in schedule], [
            ("baseline", 20, 12.0, 0.0),
            ("spike", 200, 36.0, 3.0),
            ("recovery", 20, 12.0, 0.0),
        ])

    def test_healthy_spike_passes_and_reports_admission_recovery_and_browsing(self):
        _, analysis, figs = self.judge(PASSED)
        self.assertEqual(analysis["admission"]["waiting_room_responses"], 1)
        self.assertEqual(analysis["admission"]["queued_customers"], 1)
        self.assertTrue(analysis["recovery"]["recovered"])
        self.assertEqual(analysis["recovery"]["recovery_time_s"], 2.0)
        self.assertEqual(analysis["ramp_targets"]["missed"], [])
        self.assertEqual(analysis["browsing"]["spike"]["attempts"], 1)
        self.assertIn("Admission and waiting room", figs)
        self.assertIn("Recovery and ramp targets", figs)

    def test_missed_ramp_target_is_reported_without_failing_correctness(self):
        self.run.records[1]["reached_at"] = 120.0  # After plateau_from 115.0.
        _, analysis, _ = self.judge(PASSED)
        self.assertEqual(len(analysis["ramp_targets"]["missed"]), 1)
        self.assertEqual(analysis["ramp_targets"]["missed"][0]["stage"], "spike")

    # Planted bad / missing evidence for every gate.

    def test_browsing_stopped_during_spike_is_inconclusive(self):
        self.run.records = [r for r in self.run.records if not (r.get("role") == "browse" and r.get("stage") == "spike")]
        self.judge(INCONCLUSIVE, "independent browsing")

    def test_browsing_all_failed_fails(self):
        for r in self.run.records:
            if r.get("role") == "browse":
                r["status"], r["ruling"] = 503, "replay"
        self.judge(FAILED, "browsing had successful reads")

    def test_flash_flag_false_is_inconclusive(self):
        self.run.fixture["pairs"][0]["is_flash_sale"] = False
        self.judge(INCONCLUSIVE, "flash product flag")

    def test_missing_recovery_stage_is_inconclusive(self):
        self.run.records = [r for r in self.run.records if not (r.get("kind") == "stage" and r.get("name") == "recovery")]
        self.judge(INCONCLUSIVE, "expected stages")

    def test_flash_oversell_fails(self):
        p = self.run.closing["inventory"]["pairs"][0]
        p["live_units"] = 401
        p["stock"] |= {"available": -1, "reserved": 401}
        self.judge(FAILED, "no excess in the database", "stock invariants")

    def test_missing_audit_is_inconclusive(self):
        self.run.closing = None
        self.judge(INCONCLUSIVE, "closing audit")

    def test_unexpected_conflict_fails(self):
        self.run.records.append(attempt("spike", "POST /api/cart/reserve", "flash", "f1", status=409, code="RESERVATION_CONFLICT", ruling="conflict"))
        self.judge(FAILED, "no unexpected conflicts")

    def test_missing_correlation_id_fails(self):
        self.run.records[3]["correlated"] = False
        self.judge(FAILED, "correlation ID")


if __name__ == "__main__":
    unittest.main()
