"""Planted evidence: only a complete run without a flaw passes (Flow 10 §10.4)."""

import json
import tempfile
import unittest
from pathlib import Path

from common import report
from common.verdict import EXIT_CODES, Verdict
from unit.planted import Planted, attempt, journey, reservation

PASSED, FAILED, INCONCLUSIVE = Verdict.PASSED, Verdict.FAILED, Verdict.INCONCLUSIVE


class HotSkuVerdict(unittest.TestCase):
    def setUp(self):
        self.run = Planted()

    def judge(self, expected, *because):
        with tempfile.TemporaryDirectory() as directory:
            self.run.write(directory)
            verdict, summary = report.evaluate(directory)
            report.write(Path(directory), summary)
            self.assertEqual(json.loads((Path(directory) / "summary.json").read_text())["verdict"], str(verdict))
            text = (Path(directory) / "report.md").read_text()
        broken = [c for c in summary["checks"] if c["result"] != "passed"]
        self.assertEqual(verdict, expected, broken)
        for reason in because:
            self.assertTrue(any(reason in c["check"] for c in broken), (reason, broken))
        return summary, text

    def test_a_flawless_run_passes(self):
        summary, text = self.judge(PASSED)
        self.assertEqual(summary["sales"]["oversell_units"], 0)
        self.assertEqual(summary["sales"]["acknowledged_units"], 2)
        self.assertEqual(summary["refusals"]["answers"], {"INSUFFICIENT_STOCK": 2})
        self.assertAlmostEqual(summary["dispatch_spread_ms"], 4, places=3)
        self.assertEqual(summary["metrics"]["overall"]["attempts"], 4)  # Not the idempotency case.
        self.assertIn("LOCAL RUN", text)
        self.assertIn("not M6 evidence", text)

    def test_every_stage_of_a_staged_run_is_reported_with_its_own_interval(self):
        for name, target, start, reached in (("contest", 4, 100.0, 100.2), ("idle", 8, 101.0, None)):
            self.run.records.append({"kind": "stage", "name": name, "measured": True, "target": target, "from": start,
                                     "plateau_from": start, "to": start + 0.5, "reached_at": reached, "users_at_end": 4})
        summary, text = self.judge(PASSED)
        self.assertEqual(summary["metrics"]["stages"]["contest"]["rps_sustained"], 8)  # 4 answers in its 0.5 s.
        self.assertIn("| idle | yes | 8 | missed | 4 |", text)

    def test_a_stage_that_several_workers_ran_is_one_stage(self):
        for target, start, reached in ((2, 100.0, 100.2), (3, 100.1, 100.4)):
            self.run.records.append({"kind": "stage", "name": "contest", "measured": True, "target": target, "from": start,
                                     "plateau_from": start, "to": start + 0.5, "reached_at": reached, "users_at_end": target})
        summary, text = self.judge(PASSED)
        stage, = summary["stages_run"]
        self.assertEqual((stage["target"], stage["users_at_end"], stage["from"], stage["to"]), (5, 5, 100.0, 100.6))
        self.assertIn("| contest | yes | 5 | yes | 5 |", text)

    def test_only_passed_exits_with_zero(self):
        self.assertEqual([v for v, code in EXIT_CODES.items() if code == 0], [PASSED])
        self.assertEqual(set(EXIT_CODES), set(Verdict))

    # Oversold units.

    def test_an_oversold_unit_seen_by_customers_and_database(self):
        self.run.replace("c3", attempt("c3", 200, reservation="r3"), journey("c3", "ok", "r3"))
        self.run.contest["reservations"].append(reservation("r3", "c3"))
        self.run.contest["live_units"] = self.run.contest["stock"]["reserved"] = 3
        self.run.contest["stock"]["available"] = -1
        summary, _ = self.judge(FAILED, "no excess told to customers", "no excess in the database", "invariants")
        sales = summary["sales"]
        self.assertEqual((sales["client_excess"], sales["database_excess"], sales["oversell_units"]), (1, 1, 1))

    def test_an_oversold_unit_that_only_the_database_shows(self):
        self.run.contest["reservations"].append(reservation("r3", "c3"))
        self.run.contest["live_units"] = 3
        summary, _ = self.judge(FAILED, "no excess in the database")
        self.assertEqual((summary["sales"]["client_excess"], summary["sales"]["oversell_units"]), (0, 1))

    def test_an_oversold_unit_that_only_customers_saw(self):
        self.run.replace("c3", attempt("c3", 200, reservation="r3"), journey("c3", "ok", "r3"))
        summary, _ = self.judge(FAILED, "no excess told to customers", "match by ID")
        self.assertEqual((summary["sales"]["database_excess"], summary["sales"]["oversell_units"]), (0, 1))

    def test_an_oversold_unit_fails_even_without_an_audit(self):
        self.run.replace("c3", attempt("c3", 200, reservation="r3"), journey("c3", "ok", "r3"))
        self.run.closing = None
        summary, _ = self.judge(FAILED)
        self.assertIsNone(summary["sales"]["oversell_units"])

    # Missing evidence.

    def test_a_missing_audit(self):
        for closing in (None, {}, {"inventory": None}, {"inventory": {"taken_at": "2026-12-27T10:01:00Z", "pairs": []}}):
            with self.subTest(closing=closing):
                self.run.closing = closing
                summary, text = self.judge(INCONCLUSIVE, "closing audit")
                self.assertIsNone(summary["sales"]["database_excess"])
                self.assertIn("| oversell units | missing |", text)

    def test_a_missing_opening_audit(self):
        self.run.opening = None
        self.judge(INCONCLUSIVE, "opening stock read")

    def test_an_incomplete_barrier(self):
        barrier = self.run.records[0]
        for spoiled in ({"ready": 3}, {"opened": False}):
            with self.subTest(spoiled=spoiled):
                self.run.records[0] = barrier | spoiled
                self.judge(INCONCLUSIVE, "started together")
        del self.run.records[0]
        self.judge(INCONCLUSIVE, "started together")

    def test_a_run_without_a_measured_window(self):
        window = self.run.records[1]
        for spoiled in (window | {"seconds": 0.0}, window | {"seconds": -3.0}, {"kind": "window"}):
            with self.subTest(spoiled=spoiled):
                self.run.records[1] = spoiled
                summary, _ = self.judge(INCONCLUSIVE, "measured window")
                self.assertIsNone(summary["metrics"])
        del self.run.records[1]
        self.judge(INCONCLUSIVE, "measured window")

    def test_a_queued_customer_whose_wait_was_not_recorded(self):
        self.run.records.append(attempt("c3", 429, code="WAITING_ROOM", why="retry"))
        del self.run.find("journey", "c3")["waited_s"]
        summary, _ = self.judge(FAILED, "no waiting room")
        self.assertEqual(summary["refusals"]["queue_wait_s"]["count"], 0)

    def test_a_generator_that_stopped_early(self):
        self.run.ended = False
        self.judge(INCONCLUSIVE, "records complete")

    def test_a_generator_that_failed(self):
        self.run.generator = {"exit_code": 1}
        self.judge(INCONCLUSIVE, "ended cleanly")
        self.run.generator = {"exit_code": 0}
        self.run.records.append({"kind": "fault", "error": "KeyError"})
        self.judge(INCONCLUSIVE, "ended cleanly")

    def test_a_missing_shard(self):
        self.run.settings["workers"] = 2
        self.judge(INCONCLUSIVE, "records complete")

    def test_no_evidence_at_all(self):
        with tempfile.TemporaryDirectory() as directory:
            self.assertEqual(report.evaluate(directory)[0], INCONCLUSIVE)

    def test_an_audit_after_the_first_expiry(self):
        self.run.closing["inventory"]["taken_at"] = "2026-12-27T10:05:01Z"
        self.judge(INCONCLUSIVE, "before the first expiry")

    # Unreconciled responses.

    def test_an_unreconciled_response_whose_unit_is_held(self):
        self.run.replace("c2", attempt("c2", 0), journey("c2", "unknown"))
        self.judge(INCONCLUSIVE, "every response reconciled", "reported to its customer")

    def test_an_unreconciled_response_with_a_full_sellout(self):
        self.run.replace("c4", attempt("c4", 0), journey("c4", "unknown"))
        self.judge(INCONCLUSIVE, "every response reconciled")

    def test_a_customer_without_an_outcome(self):
        self.run.replace("c4", attempt("c4", 0))
        self.judge(INCONCLUSIVE, "every customer has one outcome")

    def test_a_reservation_its_customer_was_refused(self):
        self.run.replace("c2", attempt("c2", 409, code="INSUFFICIENT_STOCK"), journey("c2", "sold_out"))
        self.judge(FAILED, "match by ID")

    def test_an_acknowledged_reservation_the_database_lacks(self):
        self.run.contest["reservations"].pop()
        self.judge(FAILED, "match by ID")

    def test_a_reservation_of_somebody_else(self):
        self.run.contest["reservations"][1]["user_id"] = "c3"
        self.judge(FAILED, "match by ID")

    def test_a_malformed_success(self):
        self.run.replace("c4", attempt("c4", 200, ruling="broken"), journey("c4", "broken"))
        self.judge(FAILED, "keeps the contract")

    # A sellout that is not one.

    def sell_one_only(self):
        self.run.contest["reservations"].pop()
        self.run.contest["live_units"] = 1
        self.run.contest["stock"] |= {"available": 1, "reserved": 1, "version": 2}

    def test_a_partial_sellout_with_refusals(self):
        self.sell_one_only()
        self.run.replace("c2", attempt("c2", 409, code="INSUFFICIENT_STOCK"), journey("c2", "sold_out"))
        self.judge(FAILED, "full sellout")

    def test_a_partial_sellout_because_time_ran_out(self):
        self.sell_one_only()
        self.run.replace("c2", attempt("c2", 429, code="SERVICE_OVERLOADED"), journey("c2", "refused"))
        self.judge(INCONCLUSIVE, "full sellout", "within the window")

    def test_no_sale_at_all(self):
        self.run.records = [r for r in self.run.records if r.get("customer") not in ("c1", "c2", "c3", "c4")]
        for customer in ("c1", "c2", "c3", "c4"):
            self.run.records += [attempt(customer, 409, code="INSUFFICIENT_STOCK"), journey(customer, "sold_out")]
        self.run.contest["reservations"].clear()
        self.run.contest["live_units"] = 0
        self.run.contest["stock"] |= {"available": 2, "reserved": 0, "version": 1}
        self.judge(FAILED, "full sellout")

    def test_one_customer_with_two_reservations(self):
        self.run.replace("c2", attempt("c2", 409, code="INSUFFICIENT_STOCK"), journey("c2", "sold_out"))
        self.run.records.append(attempt("c1", 200, reservation="r2", why="replay"))
        self.run.contest["reservations"][1]["user_id"] = "c1"
        self.judge(FAILED, "match by ID", "full sellout")

    # Changes that do not belong to the run.

    def test_an_unexpected_mutation(self):
        self.run.contest["stock"]["version"] = 5  # Such as a unit returned and taken again.
        self.judge(FAILED, "unexpected mutation")

    def test_a_released_reservation(self):
        self.run.contest["reservations"].append(reservation("r9", "c3", status="RELEASED"))
        self.judge(FAILED, "unexpected mutation")

    def test_a_restock(self):
        self.run.contest["stock"] |= {"total_stocked": 12, "available": 10}
        self.judge(FAILED, "invariants")

    def test_a_pair_that_was_already_used(self):
        self.run.opening["inventory"]["pairs"][0]["stock"] |= {"total_stocked": 3, "sold": 1}
        self.judge(FAILED, "opened untouched")

    def test_an_audit_of_another_database(self):
        self.run.contest["stock"] = None
        self.judge(FAILED, "stock row exists")

    def test_the_wrong_kind_of_product(self):
        self.run.fixture["pairs"][0]["is_flash_sale"] = True
        self.judge(INCONCLUSIVE, "product flag")

    def test_an_ordinary_product_that_queued(self):
        self.run.records.append(attempt("c3", 429, code="WAITING_ROOM", why="retry"))
        self.judge(FAILED, "no waiting room")

    def test_a_replayed_key_that_reserved_twice(self):
        self.run.records[-1]["reservation_id"] = self.run.records[-2]["reservation_id"] = "i2"
        self.run.closing["inventory"]["pairs"][1]["reservations"].append(reservation("i2", "k"))
        self.judge(FAILED, "one reservation")
