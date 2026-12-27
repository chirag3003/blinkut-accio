"""How a customer reacts to answers: Flow 10 §10.2, request discipline."""

import random
import unittest

from common.client import Customer, Request
from common.rules import Answer


def ok(reservation="r1"):
    return Answer(200, body={"reservation_id": reservation})


def refused(status, code, retry_after=None):
    headers = {} if retry_after is None else {"retry-after": str(retry_after)}
    return Answer(status, headers=headers, body={"code": code})


SHORTAGE = refused(409, "INSUFFICIENT_STOCK")
LOST = Answer(0, error="timeout")


class Script:
    """Answers in order and keeps what was sent, on a clock of its own."""

    def __init__(self, *answers):
        self.answers = list(answers)
        self.sent, self.attempts, self.waits = [], [], []
        self.now = 1000.0

    def exchange(self, request, headers, judge):
        self.sent.append((request, headers))
        answer = self.answers.pop(0)
        started, self.now = self.now, self.now + 0.01
        return answer, judge(answer), started, 10.0

    def sleep(self, seconds):
        self.waits.append(seconds)
        self.now += seconds


def reserve(script, *, key=None, window=120):
    customer = Customer(
        "c1", "secret-token", script.exchange, script.attempts.append,
        rng=random.Random(1), clock=lambda: script.now, sleep=script.sleep,
    )
    request = Request(
        "POST", "/api/cart/reserve", body={"store_id": "s", "product_id": "p", "qty": 1}, key=key,
        check=lambda body: None if body.get("reservation_id") else "no reservation_id", may_run_out=True,
    )
    return customer.ask(request, deadline=script.now + window)


class ClientRules(unittest.TestCase):
    def test_a_success_is_recorded_once(self):
        script = Script(ok())
        result = reserve(script)
        self.assertEqual((result.kind, result.body), ("ok", {"reservation_id": "r1"}))
        self.assertEqual([a["why"] for a in script.attempts], ["first"])

    def test_a_malformed_success_breaks_the_contract(self):
        for body in ({}, None, [], {"reservation_id": ""}):
            with self.subTest(body=body):
                self.assertEqual(reserve(Script(Answer(200, body=body))).kind, "broken")

    def test_a_shortage_ends_the_journey(self):
        script = Script(SHORTAGE)
        self.assertEqual(reserve(script).kind, "sold_out")
        self.assertEqual(len(script.sent), 1)

    def test_another_conflict_is_not_a_shortage(self):
        result = reserve(Script(refused(409, "RESERVATION_CONFLICT")))
        self.assertEqual((result.kind, result.code), ("conflict", "RESERVATION_CONFLICT"))

    def test_retry_after_is_obeyed_with_the_same_request(self):
        for code in ("WAITING_ROOM", "RATE_LIMIT_EXCEEDED", "SERVICE_OVERLOADED"):
            with self.subTest(code=code):
                script = Script(refused(429, code, 7), refused(429, code, 2), ok())
                self.assertEqual(reserve(script, key="k1").kind, "ok")
                self.assertEqual([a["why"] for a in script.attempts], ["first", "retry", "retry"])
                for waited, asked in zip(script.waits, (7, 2), strict=True):
                    self.assertGreater(waited, asked)
                    self.assertLess(waited, asked + 1)
                self.assertTrue(all(sent == script.sent[0] for sent in script.sent))
                self.assertEqual(script.sent[0][1]["Idempotency-Key"], "k1")

    def test_a_429_without_a_usable_retry_after_or_code_breaks_the_contract(self):
        for answer in (
            refused(429, "WAITING_ROOM"), refused(429, "WAITING_ROOM", 0),
            refused(429, "WAITING_ROOM", "soon"), refused(429, "GO_AWAY", 1),
        ):
            with self.subTest(answer=answer):
                self.assertEqual(reserve(Script(answer)).kind, "broken")

    def test_waiting_never_outlasts_the_deadline(self):
        script = Script(*[refused(429, "WAITING_ROOM", 5)] * 10)
        self.assertEqual(reserve(script, window=12).kind, "queue_abandoned")
        self.assertLess(script.now, 1012)
        script = Script(refused(429, "SERVICE_OVERLOADED", 30))
        self.assertEqual(reserve(script, window=12).kind, "refused")

    def test_a_lost_response_is_replayed_as_it_was(self):
        for failure in (LOST, Answer(0, error="transport"), refused(503, "SERVICE_UNAVAILABLE"), Answer(502)):
            with self.subTest(failure=failure):
                script = Script(failure, ok())
                self.assertEqual(reserve(script).kind, "ok")
                self.assertEqual([a["why"] for a in script.attempts], ["first", "replay"])
                self.assertEqual(script.sent[0], script.sent[1])

    def test_a_replay_honours_retry_after(self):
        script = Script(refused(503, "WAITING_ROOM_UNAVAILABLE", 5), ok())
        reserve(script)
        self.assertGreater(script.waits[0], 5)

    def test_an_answer_that_never_comes_stays_unknown(self):
        script = Script(LOST, LOST, LOST, ok())
        self.assertEqual(reserve(script).kind, "unknown")
        self.assertEqual(len(script.sent), 3)
        self.assertGreater(script.waits[1], script.waits[0])

    def test_an_unknown_write_is_not_turned_into_a_refusal(self):
        script = Script(LOST, *[refused(429, "WAITING_ROOM", 5)] * 5)
        self.assertEqual(reserve(script, window=12).kind, "unknown")

    def test_any_other_answer_breaks_the_contract(self):
        for answer in (Answer(302), refused(400, "INVALID_REQUEST"), refused(401, "UNAUTHORIZED"), Answer(404), Answer(201)):
            with self.subTest(answer=answer):
                self.assertEqual(reserve(Script(answer)).kind, "broken")

    def test_records_hold_no_token(self):
        script = Script(LOST, refused(429, "WAITING_ROOM", 1), ok())
        reserve(script)
        self.assertNotIn("secret-token", repr(script.attempts))


class CheckoutRules(unittest.TestCase):
    def test_a_checkout_in_progress_is_asked_again_with_its_key(self):
        script = Script(refused(409, "CHECKOUT_IN_PROGRESS", 1), Answer(200, body={"id": "o1", "status": "PENDING"}))
        customer = Customer("c1", "t", script.exchange, script.attempts.append, clock=lambda: script.now, sleep=script.sleep)
        result = customer.ask(Request("POST", "/api/checkout", body={"reservation_id": "r1"}, key="k"), script.now + 60)
        self.assertEqual(result.kind, "ok")
        self.assertEqual(script.sent[0], script.sent[1])
