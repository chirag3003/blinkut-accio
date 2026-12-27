"""Every customer asks for one unit at the same moment, as the evaluator does: without a key."""

import time
import uuid

from common import contract
from common.runtime import OneJourneyUser, current, on_start

REPLAYS = 2


def record(role, customer, result):
    current.recorder.write({
        "kind": "journey", "role": role, "customer": customer.id, "outcome": result.kind, "code": result.code,
        "reservation_id": (result.body or {}).get("reservation_id"), "waited_s": result.waited_s,
    })


class Contender(OneJourneyUser):
    def live(self):
        deadline = time.time() + current.settings["window_s"]
        request = contract.reserve(current.pairs["contest"], opening=True)
        record("contest", self.customer, self.customer.ask(request, deadline))


def replay_a_key():
    """One customer repeats a keyed request: every answer names the same reservation."""
    customer = current.customer(current.fixture["replayer"], current.new_session())
    request = contract.reserve(current.pairs["idempotency"], key=str(uuid.uuid4()))
    for _ in range(1 + REPLAYS):
        record("idempotency", customer, customer.ask(request, time.time() + current.settings["drain_s"]))


@on_start
def conduct():
    current.recorder.stage = "contest"
    # In flight at the deadline is at most one attempt of each customer.
    current.conduct(current.settings["window_s"], current.settings["request_timeout_s"], replay_a_key)
