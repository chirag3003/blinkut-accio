"""Planted evidence: smoke passes only if every purchase is confirmed in the database too."""

import tempfile
import unittest

from common import report
from common.verdict import Verdict
from unit.planted import TAKEN, Planted, attempt, audited, journey, reservation

CUSTOMERS = ["c1", "c2"]


def smoke():
    run = Planted()
    run.settings = {"run_id": "r", "scenario": "smoke", "variant": None, "users": 2, "duration_s": 15, "target": "local"}
    run.fixture = {"customers": CUSTOMERS, "pairs": [
        {"role": "purchase", "store_id": "s", "product_id": "p", "stock": 2, "qty": 1, "is_flash_sale": False}]}
    run.records = [{"kind": "barrier", "expected": 2, "ready": 2, "opened": True, "at": 100.0},
                   {"kind": "window", "opened_at": 100.0, "seconds": 1.0},
                   {"kind": "fact", "name": "final_availability", "value": "OUT_OF_STOCK"}]
    for n, customer in enumerate(CUSTOMERS, 1):
        run.records += [attempt(customer, 200, role="purchase", reservation=f"r{n}"),
                        journey(customer, "confirmed", f"r{n}", role="purchase") | {"order_id": f"o{n}"}]
    held = [reservation(f"r{n}", c, status="CONFIRMED") for n, c in enumerate(CUSTOMERS, 1)]
    after = audited("p", 2, held, 5) | {"live_units": 0, "confirmed_units": 2}
    after["stock"] |= {"reserved": 0, "sold": 2}
    run.opening = {"inventory": {"taken_at": "2026-12-27T10:00:00Z", "pairs": [audited("p", 2, [], 1)]}}
    run.closing = {"inventory": {"taken_at": TAKEN, "pairs": [after]}}
    return run


class SmokeVerdict(unittest.TestCase):
    def judge(self, run, expected, *because):
        with tempfile.TemporaryDirectory() as directory:
            run.write(directory)
            verdict, summary = report.evaluate(directory)
        broken = [c for c in summary["checks"] if c["result"] != "passed"]
        self.assertEqual(verdict, expected, broken)
        for reason in because:
            self.assertTrue(any(reason in c["check"] for c in broken), (reason, broken))

    def test_a_flawless_run_passes(self):
        self.judge(smoke(), Verdict.PASSED)

    def test_no_reservation_and_no_order_do_not_pass(self):
        run = smoke()
        for record in run.records:
            record.pop("order_id", None)
            if record.get("reservation_id"):
                record["reservation_id"] = None
        after = run.closing["inventory"]["pairs"][0]
        after |= {"reservations": [], "confirmed_units": 0}
        after["stock"] |= {"available": 2, "sold": 0, "version": 1}
        self.judge(run, Verdict.FAILED, "one order", "confirmed units")

    def test_one_order_for_two_customers(self):
        run = smoke()
        run.find("journey", "c2")["order_id"] = "o1"
        self.judge(run, Verdict.FAILED, "one order")


if __name__ == "__main__":
    unittest.main()
