"""Planted evidence: nobody charged twice or left without an outcome (Flow 10 §10.6)."""

import tempfile
import unittest
from pathlib import Path

from common import report
from common.verdict import Verdict
from unit.planted_purchase import PlantedPurchase, attempt, journey

PASSED, FAILED, INCONCLUSIVE = Verdict.PASSED, Verdict.FAILED, Verdict.INCONCLUSIVE


class PurchaseVerdict(unittest.TestCase):
    def setUp(self):
        self.run = PlantedPurchase()

    def judge(self, expected, *because):
        with tempfile.TemporaryDirectory() as directory:
            self.run.write(directory)
            verdict, summary = report.evaluate(directory)
            report.write(Path(directory), summary)
            self.text = (Path(directory) / "report.md").read_text()
        broken = [c for c in summary["checks"] if c["result"] != "passed"]
        self.assertEqual(verdict, expected, broken)
        for reason in because:
            self.assertTrue(any(reason in c["check"] for c in broken), (reason, broken))
        return summary

    def test_a_flawless_run_passes(self):
        summary = self.judge(PASSED)
        sales = summary["sales"]
        self.assertEqual((sales["oversell_units"], sales["acknowledged_units"], sales["confirmed_units"]), (0, 1, 1))
        figures = summary["figures"]
        self.assertEqual(figures["Orders"]["confirmed"], 1)
        self.assertEqual(figures["Orders"]["confirmed per second"], 0.0)  # Confirmed by the database's clock, long ago.
        self.assertEqual(figures["Payments"]["profile"], "mixed")  # As the operator named it.
        self.assertEqual(figures["Payments"]["provider scenarios"], "failure, success")
        self.assertEqual(figures["Initiation to confirmation, s"]["by the database, p50"], 2.0)
        self.assertEqual(figures["Initiation to confirmation, s"]["seen by customers, p50"], 2.1)
        self.assertEqual(figures["Checkout initiation"]["attempts"], 2)  # Not the polls or the preparation.
        self.assertEqual(figures["Checkout initiation"]["polls"], 1)
        self.assertEqual(figures["Preparation"]["requests"], 2)
        self.assertIn("## Payments", self.text)

    # Missing evidence never passes.

    def test_no_payment_evidence(self):
        del self.run.closing["checkout"]
        self.judge(INCONCLUSIVE, "payment evidence")

    def test_payment_evidence_with_a_list_missing(self):
        for name in ("orders", "attempts", "payments", "refunds", "inbox", "events"):
            with self.subTest(name=name):
                self.run = PlantedPurchase()
                del self.run.money[name]
                self.judge(INCONCLUSIVE, "payment evidence")

    def test_no_audit_at_all(self):
        self.run.closing = None
        self.judge(INCONCLUSIVE, "closing audit", "payment evidence")

    def test_nothing_was_bought(self):
        for name in self.run.money:
            if name != "taken_at":
                self.run.money[name] = []
        self.run.records = self.run.records[:3]
        self.run.stock.update({"reservations": [], "confirmed_units": 0,
                           "stock": {"total_stocked": 10, "available": 10, "reserved": 0, "sold": 0, "version": 1}})
        self.judge(INCONCLUSIVE, "purchases were made")

    def test_an_order_still_pending(self):
        self.run.money["orders"][1]["status"] = "PENDING"
        self.judge(INCONCLUSIVE, "reached an outcome")

    def test_a_customer_who_never_saw_an_outcome(self):
        self.run.find("journey", "c2")["outcome"] = "unconfirmed"
        self.judge(INCONCLUSIVE, "decided")

    def test_two_workers_that_both_finished(self):
        self.run.records.append({"kind": "fact", "name": "unfinished_journeys", "value": 0})
        self.run.settings["workers"] = 1
        self.judge(INCONCLUSIVE, "journey finished")  # One worker too many, or one too few.

    def test_journeys_cut_off(self):
        self.run.records[2]["value"] = 3
        self.judge(INCONCLUSIVE, "journey finished")

    def test_a_run_that_ran_out_of_stock(self):
        self.run.records.append(attempt("c1", "POST /api/cart/reserve", status=409, code="INSUFFICIENT_STOCK",
                                        ruling="shortage", phase="preparation"))
        self.judge(INCONCLUSIVE, "stock lasted")

    def test_a_callback_not_yet_applied(self):
        self.run.money["inbox"][0]["status"] = "RECEIVED"
        self.judge(INCONCLUSIVE, "callback was applied")

    # Duplicates.

    def test_a_duplicate_order(self):
        self.run.money["orders"].append(self.run.money["orders"][0] | {"id": "o3", "status": "CANCELLED"})
        self.judge(FAILED, "one order for each reservation")

    def test_a_duplicate_capture(self):
        self.run.money["payments"].append(self.run.money["payments"][0] | {"payment_id": "pay3"})
        self.judge(FAILED, "no duplicate capture")

    def test_a_duplicate_refund(self):
        self.refunded()
        self.run.money["refunds"].append(self.run.money["refunds"][0] | {"refund_id": "ref2"})
        self.judge(FAILED, "no duplicate refund")

    def test_a_sale_announced_twice(self):
        self.run.money["events"].append({"order_id": "o1", "event_type": "OrderConfirmed"})
        self.judge(FAILED, "no duplicate business effect")

    def test_two_callbacks_applied_for_one_capture(self):
        self.run.money["inbox"].append(self.run.money["inbox"][0] | {"event_id": "again"})
        self.judge(FAILED, "no duplicate business effect")

    # Unmatched records.

    def test_an_order_the_customer_was_told_of_is_missing(self):
        del self.run.money["orders"][1]
        self.judge(FAILED, "told")

    def test_an_order_nobody_was_told_of(self):
        self.run.records = [r for r in self.run.records if r.get("order_id") != "o2"]
        self.run.records.append(journey("c2", "conflict", "r2", None))
        self.judge(FAILED, "told")

    def test_an_untold_order_of_a_customer_whose_journey_was_cut_off(self):
        self.run.records = [r for r in self.run.records if r.get("order_id") != "o2"]
        self.run.records[2]["value"] = 1
        self.judge(INCONCLUSIVE, "answered")

    def test_a_reservation_nobody_was_told_of(self):
        self.run.find("attempt", "c2")["reservation_id"] = None
        self.judge(FAILED, "told")

    def test_a_reservation_whose_answer_was_lost(self):
        self.run.find("attempt", "c2").update(reservation_id=None, ruling="replay", status=0)
        self.judge(INCONCLUSIVE, "answered")

    def test_an_order_of_an_unknown_reservation(self):
        self.run.money["orders"][1]["reservation_id"] = "r9"
        self.judge(FAILED, "audited reservation")

    def test_a_payment_without_an_attempt(self):
        self.run.money["payments"].append(self.run.money["payments"][1] | {"payment_id": "pay9", "payment_attempt_id": "a9"})
        self.judge(FAILED, "belongs to an order")

    def test_a_callback_for_an_unknown_payment(self):
        self.run.money["inbox"][1]["payment_id"] = "pay9"
        self.judge(FAILED, "belongs to an order")

    def test_a_quarantined_callback(self):
        self.run.money["inbox"][1]["status"] = "DEAD_LETTER"
        self.judge(FAILED, "callback was applied")

    # Money that is not accounted for.

    def test_a_confirmed_order_without_a_capture(self):
        self.run.money["payments"][0]["status"] = "FAILED"
        self.judge(FAILED, "confirmed order")

    def test_a_confirmed_order_without_a_sale(self):
        self.run.stock["reservations"][0]["status"] = "RELEASED"
        self.run.stock.update({"confirmed_units": 0,
                           "stock": {"total_stocked": 10, "available": 10, "reserved": 0, "sold": 0, "version": 5}})
        self.judge(FAILED, "confirmed order")

    def test_a_capture_for_a_cancelled_order(self):
        self.run.money["payments"][1]["status"] = "SUCCEEDED"
        self.judge(FAILED, "accounted for")

    def test_a_capture_that_was_refunded(self):
        self.refunded()
        self.judge(PASSED)

    def test_a_charge_of_the_wrong_amount(self):
        self.run.money["payments"][0]["amount"] = 90
        self.judge(FAILED, "accounted for")

    def test_a_refund_still_outstanding(self):
        self.refunded()
        self.run.money["refunds"][0]["status"] = "PENDING"
        self.run.money["orders"][1]["status"] = "REFUND_PENDING"
        self.judge(INCONCLUSIVE, "accounted for", "reached an outcome")

    def refunded(self):
        self.run.money["payments"][1]["status"] = "SUCCEEDED"
        self.run.money["orders"][1]["status"] = "REFUNDED"
        self.run.money["refunds"] = [{"refund_id": "ref1", "payment_id": "pay2", "amount": 100, "status": "SUCCEEDED"}]

    # Stock, with releases and sales.

    def test_a_release_that_did_not_happen(self):
        self.run.stock["reservations"][1]["status"] = "ACTIVE"
        self.run.stock.update({"live_units": 1,
                           "stock": {"total_stocked": 10, "available": 8, "reserved": 1, "sold": 1, "version": 4}})
        self.judge(FAILED, "released")

    def test_an_unexplained_stock_movement(self):
        self.run.stock["stock"]["version"] = 7
        self.judge(FAILED, "unexpected mutation")

    def test_more_sold_than_stocked(self):
        self.run.fixture["pairs"][0]["stock"] = 0
        self.judge(FAILED, "no excess in the database")


if __name__ == "__main__":
    unittest.main()
