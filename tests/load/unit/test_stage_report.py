"""Tests for plateau/transition reporting, stage labels and performance targets."""

import json
import tempfile
import unittest
from pathlib import Path

from common import stage_report
from common.evidence import Evidence
from common.verdict import Checks, Verdict


def stage_record(name, target, start, plateau_from, end, reached_at=None, users_at_end=None, measured=True):
    return {
        "kind": "stage", "name": name, "measured": measured, "target": target,
        "from": start, "plateau_from": plateau_from, "to": end,
        "reached_at": plateau_from if reached_at is None else reached_at,
        "users_at_end": target if users_at_end is None else users_at_end,
    }


def attempt(stage, *, at=100.0, ms=25.0, route="POST /api/cart/reserve", status=200, code=None,
            ruling="accept", phase="measured", customer="c1", role="p0", correlated=True, error=None):
    return {
        "kind": "attempt", "phase": phase, "stage": stage, "role": role, "at": at, "ms": ms,
        "route": route, "customer": customer, "why": "first", "status": status, "code": code,
        "error": error, "ruling": ruling, "reason": "", "expected": ruling in ("accept", "shortage", "wait"),
        "correlated": correlated, "reservation_id": None,
    }


def make_evidence(records, settings=None):
    directory = tempfile.TemporaryDirectory()
    root = Path(directory.name)
    (root / "settings.json").write_text(json.dumps(settings or {"run_id": "r", "profile": "standard", "workers": 1}))
    (root / "fixture.json").write_text(json.dumps({"customers": ["c1"], "pairs": []}))
    (root / "generator.json").write_text(json.dumps({"exit_code": 0}))
    all_records = [*records, {"kind": "end", "records": len(records)}]
    (root / "shard-local.jsonl").write_text("".join(json.dumps(r) + "\n" for r in all_records))
    return directory, Evidence(root)


class StageReportTests(unittest.TestCase):
    def test_plateaus_are_reported_apart_from_transitions(self):
        records = [
            {"kind": "window", "opened_at": 100.0, "seconds": 20.0},
            stage_record("10%", 10, 100.0, 105.0, 120.0, reached_at=104.0),
            attempt("10% ramp", at=101.0, ms=400.0, route="GET /api/stores/{storeId}/products"),
            attempt("10%", at=106.0, ms=20.0, route="GET /api/stores/{storeId}/products"),
            attempt("10%", at=107.0, ms=30.0, route="GET /api/stores/{storeId}/products"),
        ]
        tmp, ev = make_evidence(records)
        self.addCleanup(tmp.cleanup)
        stages = stage_report.summarize_stages(ev)
        self.assertEqual(len(stages), 1)
        s = stages[0]
        self.assertEqual(s["name"], "10%")
        self.assertEqual(s["transition"]["attempts"], 1)
        self.assertEqual(s["transition"]["latency_ms"]["all"]["p95"], 400.0)
        self.assertEqual(s["plateau"]["attempts"], 2)
        self.assertEqual(s["plateau"]["latency_ms"]["all"]["p95"], 30.0)
        self.assertTrue(s["establishes_capacity"])
        self.assertEqual(s["label"], "healthy")
        self.assertFalse(s["missed_ramp"])

    def test_depleted_stock_stage_is_labelled_and_not_capacity(self):
        records = [
            {"kind": "window", "opened_at": 100.0, "seconds": 20.0},
            stage_record("100%", 100, 100.0, 105.0, 120.0, reached_at=105.0),
            attempt("100%", at=106.0, status=409, code="INSUFFICIENT_STOCK", ruling="shortage"),
            attempt("100%", at=107.0, status=409, code="INSUFFICIENT_STOCK", ruling="shortage"),
            attempt("100%", at=108.0, status=200, ruling="accept"),
        ]
        tmp, ev = make_evidence(records)
        self.addCleanup(tmp.cleanup)
        s = stage_report.summarize_stages(ev)[0]
        self.assertIn("depleted_stock", s["labels"])
        self.assertFalse(s["establishes_capacity"])
        self.assertIn("not capacity", s["label"])

    def test_mostly_refusals_stage_is_labelled_and_not_capacity(self):
        records = [
            {"kind": "window", "opened_at": 100.0, "seconds": 20.0},
            stage_record("100%", 100, 100.0, 105.0, 120.0, reached_at=105.0),
            attempt("100%", at=106.0, route="GET /api/stores/{storeId}/products", status=429, code="RATE_LIMIT_EXCEEDED", ruling="wait"),
            attempt("100%", at=107.0, route="GET /api/stores/{storeId}/products", status=429, code="RATE_LIMIT_EXCEEDED", ruling="wait"),
            attempt("100%", at=108.0, route="GET /api/stores/{storeId}/products", status=200, ruling="accept"),
        ]
        tmp, ev = make_evidence(records)
        self.addCleanup(tmp.cleanup)
        s = stage_report.summarize_stages(ev)[0]
        self.assertIn("mostly_refusals", s["labels"])
        self.assertFalse(s["establishes_capacity"])
        self.assertIn("not capacity", s["label"])

    def test_missed_ramp_target_is_detected(self):
        records = [
            {"kind": "window", "opened_at": 100.0, "seconds": 20.0},
            stage_record("spike", 200, 100.0, 103.0, 120.0, reached_at=108.0),
            stage_record("missed", 200, 120.0, 123.0, 140.0, reached_at=None, users_at_end=150),
            attempt("spike", at=106.0),
            attempt("missed", at=126.0),
        ]
        # Stage record helper defaulted reached_at=None -> plateau_from; overwrite explicitly.
        records[2]["reached_at"] = None
        tmp, ev = make_evidence(records)
        self.addCleanup(tmp.cleanup)
        stages = stage_report.summarize_stages(ev)
        self.assertTrue(stages[0]["missed_ramp"])
        self.assertTrue(stages[1]["missed_ramp"])
        self.assertIn("ramp_target_missed", stages[0]["labels"])

    def test_missed_performance_targets_reported_without_changing_correctness_verdict(self):
        records = [
            {"kind": "window", "opened_at": 100.0, "seconds": 20.0},
            stage_record("100%", 100, 100.0, 105.0, 120.0, reached_at=104.0),
            attempt("100%", at=106.0, ms=350.0, route="GET /api/stores/{storeId}/products"),  # > 250 ms target
            attempt("100%", at=107.0, ms=700.0, route="POST /api/cart/reserve"),  # > 500 ms target
            attempt("100%", at=108.0, ms=1200.0, route="POST /api/checkout"),  # > 1000 ms target
            attempt("100%", at=109.0, ms=50.0, route="POST /api/cart/reserve", status=503, ruling="replay"),  # > 1% err
            {"kind": "fact", "name": "unfinished_journeys", "value": 0},
        ]
        tmp, ev = make_evidence(records)
        self.addCleanup(tmp.cleanup)
        checks = Checks()
        stage_report.check_staged_run(checks, ev, ["100%"])
        self.assertEqual(checks.verdict, Verdict.PASSED)

        stages = stage_report.summarize_stages(ev)
        targets = stage_report.evaluate_targets(ev, stages)
        self.assertFalse(targets["all_met"])
        missed_names = {t["name"] for t in targets["missed"]}
        self.assertIn("technical_error_rate", missed_names)
        self.assertIn("catalog_p95_ms", missed_names)
        self.assertIn("reservation_p95_ms", missed_names)
        self.assertIn("checkout_p95_ms", missed_names)
        # Verdict remains PASSED.
        self.assertEqual(checks.verdict, Verdict.PASSED)


if __name__ == "__main__":
    unittest.main()
