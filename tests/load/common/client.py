"""One customer who repeats a request until it has a definite outcome.

The transport, clock and sleep are given, so the same rules run in Locust and
in the unit tests.
"""

import random
import time
import uuid
from dataclasses import dataclass, field
from typing import Callable

from common.rules import QUEUED, Action, judge

MAX_REPLAYS = 2  # Of a request whose effect is unknown.
BACKOFF_S = 0.5
JITTER_S = (0.02, 0.5)  # Added to every wait, so that customers spread out.


@dataclass(frozen=True)
class Request:
    method: str
    route: str  # The route template, which names it in every report.
    path: str = ""  # Only if it differs from the template.
    body: dict | None = None
    key: str | None = None  # Idempotency-Key.
    check: Callable[[dict], str | None] = lambda body: None
    may_run_out: bool = False  # INSUFFICIENT_STOCK is a possible outcome.
    guest: bool = False  # Send no token.
    success: int = 200
    facts: dict = field(default_factory=dict)  # Copied to every attempt record.

    @property
    def name(self):
        return f"{self.method} {self.route}"


@dataclass(frozen=True)
class Result:
    # ok, sold_out, conflict: the service decided.
    # queue_abandoned, refused: still turned away at the deadline.
    # unknown: it may or may not have happened. broken: contract failure.
    kind: str
    code: str = ""
    body: dict | None = None
    waited_s: float = 0.0  # From the first attempt to the last answer.


class Customer:
    def __init__(self, id, token, exchange, record, *, rng=random, clock=time.time, sleep=time.sleep, timer=time.monotonic):
        """exchange(request, headers, judge) returns (answer, ruling, start, ms)."""
        self.id, self._token = id, token
        self._exchange, self._record = exchange, record
        self._rng, self._clock, self._sleep, self._timer = rng, clock, sleep, timer

    def ask(self, request, deadline):
        headers = {"X-Correlation-ID": str(uuid.uuid4())}
        if not request.guest:
            headers["Authorization"] = f"Bearer {self._token}"
        if request.key:
            headers["Idempotency-Key"] = request.key
        began, why, replays, uncertain = self._timer(), "first", 0, False

        def end(kind, code="", body=None):
            return Result(kind, code, body, self._timer() - began)

        while True:
            answer, ruling, started, ms = self._exchange(
                request, headers, lambda a: judge(a, request.check, request.may_run_out, request.success))
            self._record({
                "kind": "attempt", "at": started, "ms": ms, "route": request.name, "customer": self.id, "why": why,
                "status": answer.status, "code": answer.code, "error": answer.error,
                "ruling": ruling.action.value, "reason": ruling.reason, "expected": ruling.expected,
                "correlated": answer.headers.get("x-correlation-id") == headers["X-Correlation-ID"],
                "reservation_id": answer.body.get("reservation_id") if ruling.action is Action.ACCEPT and request.may_run_out else None,
                "order_id": answer.body.get("id") if ruling.action is Action.ACCEPT and request.route == "/api/checkout" else None,
                **request.facts,
            })
            match ruling.action:
                case Action.ACCEPT:
                    return end("ok", body=answer.body)
                case Action.SHORTAGE:
                    return end("sold_out", ruling.reason)
                case Action.CONFLICT:
                    return end("conflict", ruling.reason)
                case Action.BROKEN:
                    return end("broken", ruling.reason)
                case Action.WAIT:
                    why, wait = "retry", ruling.wait
                case Action.REPLAY:
                    uncertain = True
                    if replays == MAX_REPLAYS:
                        return end("unknown", ruling.reason)
                    why, wait = "replay", max(ruling.wait, BACKOFF_S * 2**replays)
                    replays += 1
            wait += self._rng.uniform(*JITTER_S)
            if self._clock() + wait >= deadline:
                # A refusal of the replay says nothing about the request before it.
                if uncertain:
                    return end("unknown", ruling.reason)
                return end("queue_abandoned" if ruling.reason == QUEUED else "refused", ruling.reason)
            self._sleep(wait)
