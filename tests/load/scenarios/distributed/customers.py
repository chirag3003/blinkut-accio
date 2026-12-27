"""Reserve, verify via cart, then explicitly cancel before the next cycle across distinct pairs."""

import random
import time
import uuid

import gevent

from common import contract, stage_report
from common.runtime import current, on_start
from common.stages import LoopingUser, StagedShape, conduct, quarters

PAUSE_S = (0.3, 0.5)  # Stays comfortably within the 10 req/s per-customer cart budget.


class Shape(StagedShape):
    pass


class Distributor(LoopingUser):
    def __init__(self, environment):
        super().__init__(environment)
        self._worker = getattr(current, "index", 0)
        self.rng = random.Random(f"{current.settings['seed']}:{self._worker}:{self.index}")
        self._pairs = current.fixture["pairs"]
        self._cycle = 0

    def journey(self):
        pair = self._pairs[(self.index + self._worker + self._cycle) % len(self._pairs)]
        self._cycle += 1
        timeout = min(current.settings["window_s"], current.settings["request_timeout_s"] * 2)
        deadline = time.time() + timeout

        reserved = self.customer.ask(contract.reserve(pair, key=str(uuid.uuid4()), operation="reserve"), deadline)
        if reserved.kind != "ok":
            current.recorder.write({
                "kind": "journey", "role": pair["role"], "customer": self.customer.id,
                "outcome": reserved.kind, "code": reserved.code, "waited_s": reserved.waited_s,
            })
            gevent.sleep(self.rng.uniform(*PAUSE_S))
            return

        res_id = reserved.body["reservation_id"]
        verified = self.customer.ask(stage_report.cart_request(pair["role"], res_id, pair, operation="verify"), deadline)
        cancel_deadline = max(deadline, time.time() + current.settings["request_timeout_s"] * 2)
        cancelled = self.customer.ask(contract.cancel(res_id, role=pair["role"], operation="cancel"), cancel_deadline)

        if verified.kind == "ok" and cancelled.kind == "ok":
            outcome, code = "released", ""
        elif verified.kind != "ok":
            outcome, code = f"verify_{verified.kind}", verified.code
        else:
            outcome, code = f"cancel_{cancelled.kind}", cancelled.code

        current.recorder.write({
            "kind": "journey", "role": pair["role"], "customer": self.customer.id,
            "outcome": outcome, "code": code, "reservation_id": res_id, "waited_s": reserved.waited_s,
        })
        gevent.sleep(self.rng.uniform(*PAUSE_S))


@on_start
def run():
    conduct(quarters(current.settings["users"], current.settings["duration_s"]))
