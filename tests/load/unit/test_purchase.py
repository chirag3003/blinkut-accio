"""One purchase: initiate with one key, poll until there is an outcome."""

import random
import unittest

from common import contract, purchase
from common.client import Customer
from common.rules import Answer
from unit.test_client import Script, refused

PENDING = Answer(200, body={"id": "o1", "reservation_id": "r1", "status": "PENDING"})
CONFIRMED = Answer(200, body={"id": "o1", "reservation_id": "r1", "status": "CONFIRMED"})
STARTED = Answer(200, body={"id": "o1", "status": "PENDING"})


class Purchase(unittest.TestCase):
    def customer(self, script):
        return Customer("c1", "secret-token", script.exchange, script.attempts.append,
                        rng=random.Random(1), clock=lambda: script.now, sleep=script.sleep, timer=lambda: script.now)

    def pay(self, script, window=120):
        return purchase.pay(self.customer(script), "r1", script.now + window,
                            rng=random.Random(1), clock=lambda: script.now, sleep=script.sleep, timer=lambda: script.now)

    def test_a_confirmed_purchase(self):
        script = Script(refused(409, "CHECKOUT_IN_PROGRESS", 1), STARTED, PENDING, CONFIRMED)
        result = self.pay(script)
        self.assertEqual((result["outcome"], result["order_id"]), ("confirmed", "o1"))
        self.assertGreater(result["confirmation_s"], 5)  # The wait to initiate and two polls.
        first, again = script.sent[0], script.sent[1]
        self.assertEqual(first[1]["Idempotency-Key"], again[1]["Idempotency-Key"])
        self.assertTrue(all(2 <= wait for wait in script.waits[-2:]))
        self.assertEqual([a["order_id"] for a in script.attempts], [None, "o1", None, None])
        self.assertEqual(script.attempts[1]["of"], "r1")

    def test_an_order_that_stays_pending(self):
        result = self.pay(Script(STARTED, *[PENDING] * 10), window=10)
        self.assertEqual((result["outcome"], result["confirmation_s"]), ("unconfirmed", None))

    def test_a_declined_payment(self):
        declined = Answer(200, body={"id": "o1", "reservation_id": "r1", "status": "PAYMENT_FAILED"})
        self.assertEqual(self.pay(Script(STARTED, declined))["outcome"], "payment_failed")

    def test_an_initiation_that_never_answered_starts_no_second_one(self):
        script = Script(*[Answer(0, error="timeout")] * 3)
        result = self.pay(script)
        self.assertEqual((result["outcome"], result["order_id"]), ("unknown", None))
        self.assertEqual(len({headers["Idempotency-Key"] for _, headers in script.sent}), 1)

    def test_a_release_is_recorded(self):
        script = Script(Answer(204))
        result = self.customer(script).ask(contract.cancel("r1"), script.now + 10)
        self.assertEqual(result.kind, "ok")
        self.assertEqual((script.attempts[0]["releases"], script.attempts[0]["ruling"]), ("r1", "accept"))


if __name__ == "__main__":
    unittest.main()
