"""Planted-evidence gate tests, profile checks and fixture tests for catalog."""

import json
import tempfile
import unittest
from copy import deepcopy
from pathlib import Path

from common import report, settings
from common.evidence import Evidence
from common.verdict import Verdict

PASSED, FAILED, INCONCLUSIVE = Verdict.PASSED, Verdict.FAILED, Verdict.INCONCLUSIVE
T0, T1 = "2026-12-27T10:00:00Z", "2026-12-27T10:01:00Z"


def untouched_pair(store, product, stock=10):
    return {
        "store_id": store, "product_id": product, "live_units": 0, "confirmed_units": 0,
        "stock": {"total_stocked": stock, "available": stock, "reserved": 0, "sold": 0, "version": 1},
        "reservations": [],
    }


def read_attempt(stage, *, role="store-0", phase="measured", cache_window="warm", at=100.0, ms=12.0,
                 status=200, code=None, ruling="accept", correlated=True, error=None):
    return {
        "kind": "attempt", "phase": phase, "stage": stage, "role": role, "cache_window": cache_window,
        "at": at, "ms": ms, "route": "GET /api/stores/{storeId}/products", "customer": "guest-0",
        "why": "first", "status": status, "code": code, "error": error, "ruling": ruling, "reason": "",
        "expected": ruling in ("accept", "shortage", "wait"), "correlated": correlated, "reservation_id": None,
    }


class PlantedCatalog:
    def __init__(self):
        self.settings = {"run_id": "cat1", "scenario": "catalog", "profile": "small", "users": 100,
                         "duration_s": 30, "target": "local", "workers": 1}
        self.fixture = {
            "customers": ["guest-0", "guest-1"],
            "pairs": [
                {"role": "store-0", "store_id": "s0", "product_id": "p", "stock": 10, "qty": 1, "is_flash_sale": False},
                {"role": "store-1", "store_id": "s1", "product_id": "p", "stock": 10, "qty": 1, "is_flash_sale": False},
            ],
        }
        self.records = [
            {"kind": "fact", "name": "source_ips", "value": 1},
            {"kind": "fact", "name": "cold_window", "value": {"opened_at": 95.0, "seconds": 0.5, "stores": 2}},
            read_attempt("cold", role="store-0", phase="cold", cache_window="cold", at=95.0, ms=45.0),
            read_attempt("cold", role="store-1", phase="cold", cache_window="cold", at=95.1, ms=50.0),
            {"kind": "stage", "name": "10%", "measured": True, "target": 10, "from": 100.0, "plateau_from": 102.0, "to": 107.5, "reached_at": 101.5, "users_at_end": 10},
            {"kind": "stage", "name": "25%", "measured": True, "target": 25, "from": 107.5, "plateau_from": 109.5, "to": 115.0, "reached_at": 109.0, "users_at_end": 25},
            {"kind": "stage", "name": "50%", "measured": True, "target": 50, "from": 115.0, "plateau_from": 117.0, "to": 122.5, "reached_at": 116.5, "users_at_end": 50},
            {"kind": "stage", "name": "100%", "measured": True, "target": 100, "from": 122.5, "plateau_from": 124.5, "to": 130.0, "reached_at": 124.0, "users_at_end": 100},
            read_attempt("10% ramp", role="store-0", at=100.5, ms=25.0),
            read_attempt("10%", role="store-0", at=103.0, ms=10.0),
            read_attempt("25%", role="store-1", at=110.0, ms=12.0),
            read_attempt("50%", role="store-0", at=118.0, ms=15.0),
            read_attempt("100%", role="store-1", at=126.0, ms=18.0),
            {"kind": "window", "opened_at": 100.0, "seconds": 30.0},
            {"kind": "fact", "name": "unfinished_journeys", "value": 0},
        ]
        self.opening = {"inventory": {"taken_at": T0, "pairs": [untouched_pair("s0", "p"), untouched_pair("s1", "p")]}}
        self.closing = {"inventory": {"taken_at": T1, "pairs": [untouched_pair("s0", "p"), untouched_pair("s1", "p")]}}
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


class CatalogVerdictTests(unittest.TestCase):
    def setUp(self):
        self.run = PlantedCatalog()

    def judge(self, expected, *because):
        with tempfile.TemporaryDirectory() as directory:
            self.run.write(directory)
            verdict, summary = report.evaluate(directory)
            from scenarios.catalog import gates
            analysis = gates.analyze(Evidence(directory))
            figs = gates.figures(Evidence(directory))
        broken = [c for c in summary["checks"] if c["result"] != "passed"]
        self.assertEqual(verdict, expected, broken)
        for reason in because:
            self.assertTrue(any(reason in c["check"] for c in broken), (reason, broken))
        return summary, analysis, figs

    def test_profiles_match_flow_10(self):
        for profile, users, duration in (("small", 100, 30), ("standard", 1000, 180), ("stress", 5000, 300)):
            run, = settings.resolve({"scenario": "catalog", "profile": profile, "host": "http://127.0.0.1:8080"})
            self.assertEqual((run["users"], run["duration_s"]), (users, duration))

    def test_healthy_catalog_run_passes_and_separates_cold_and_warm(self):
        summary, analysis, figs = self.judge(PASSED)
        from common import render
        md = render.run(summary)
        self.assertIn("## Cache windows", md)
        self.assertIn("## IP limits vs service saturation", md)
        self.assertIn("healthy", md)
        self.assertEqual(analysis["cold"]["attempts"], 2)
        self.assertEqual(analysis["warm"]["attempts"], 5)
        self.assertEqual(analysis["cold"]["latency_ms"]["success"]["p95"], 50.0)
        self.assertEqual(analysis["warm"]["latency_ms"]["success"]["p95"], 25.0)
        self.assertEqual(analysis["throttling"]["ip_rate_limited"], 0)
        self.assertEqual(analysis["throttling"]["service_overloaded"], 0)
        self.assertIn("Cache windows", figs)
        self.assertIn("IP limits vs service saturation", figs)

    def test_ip_rate_limits_reported_apart_from_service_saturation(self):
        self.run.records.extend([
            read_attempt("100%", at=127.0, status=429, code="RATE_LIMIT_EXCEEDED", ruling="wait"),
            read_attempt("100%", at=127.1, status=429, code="RATE_LIMIT_EXCEEDED", ruling="wait"),
            read_attempt("100%", at=127.2, status=429, code="SERVICE_OVERLOADED", ruling="wait"),
            read_attempt("100%", at=127.3, status=503, code="SERVICE_UNAVAILABLE", ruling="replay"),
        ])
        _, analysis, _ = self.judge(PASSED)
        self.assertEqual(analysis["throttling"]["ip_rate_limited"], 2)
        self.assertEqual(analysis["throttling"]["service_overloaded"], 1)
        self.assertEqual(analysis["throttling"]["server_errors_and_lost"], 1)
        self.assertEqual(analysis["throttling"]["diagnosis"], "both_ip_limit_and_saturation")

    def test_missed_latency_target_does_not_fail_correctness(self):
        for r in self.run.records:
            if r.get("kind") == "attempt" and r.get("cache_window") == "warm":
                r["ms"] = 400.0
        _, analysis, _ = self.judge(PASSED)
        self.assertFalse(analysis["targets"]["all_met"])
        self.assertIn("catalog_p95_ms", {t["name"] for t in analysis["targets"]["missed"]})

    # Planted bad / missing evidence for every gate.

    def test_missing_cold_window_is_inconclusive(self):
        self.run.records = [r for r in self.run.records if r.get("cache_window") != "cold"]
        self.judge(INCONCLUSIVE, "cold cache window")

    def test_missing_warm_window_is_inconclusive(self):
        self.run.records = [r for r in self.run.records if r.get("cache_window") != "warm"]
        self.judge(INCONCLUSIVE, "warm cache window")

    def test_zero_successful_cold_reads_fails(self):
        for r in self.run.records:
            if r.get("cache_window") == "cold":
                r["status"], r["ruling"] = 503, "replay"
        self.judge(FAILED, "cold window had successful reads")

    def test_zero_successful_warm_reads_fails(self):
        for r in self.run.records:
            if r.get("cache_window") == "warm":
                r["status"], r["ruling"] = 503, "replay"
        self.judge(FAILED, "warm window had successful reads")

    def test_missing_stage_is_inconclusive(self):
        self.run.records = [r for r in self.run.records if not (r.get("kind") == "stage" and r.get("name") == "100%")]
        self.judge(INCONCLUSIVE, "expected stages")

    def test_missing_source_ips_is_inconclusive(self):
        self.run.records = [r for r in self.run.records if r.get("name") != "source_ips"]
        self.judge(INCONCLUSIVE, "source IPs")

    def test_unfinished_journeys_is_inconclusive(self):
        for r in self.run.records:
            if r.get("name") == "unfinished_journeys":
                r["value"] = 2
        self.judge(INCONCLUSIVE, "unfinished")

    def test_missing_correlation_id_fails(self):
        self.run.records[8]["correlated"] = False
        self.judge(FAILED, "correlation ID")

    def test_missing_audit_is_inconclusive(self):
        self.run.closing = None
        self.judge(INCONCLUSIVE, "closing audit")

    def test_unexpected_stock_mutation_fails(self):
        self.run.closing["inventory"]["pairs"][0]["stock"]["available"] = 9
        self.judge(FAILED, "stock invariants")

    def test_contract_failure_fails(self):
        self.run.records.append(read_attempt("100%", status=200, ruling="broken"))
        self.judge(FAILED, "keeps the contract")


if __name__ == "__main__":
    unittest.main()
