"""20% independent catalog readers and 80% flash-product contenders across baseline, spike and recovery."""

import random
import time
import uuid

import gevent

from common import contract
from common.runtime import current, on_start
from common.stages import LoopingUser, Stage, StagedShape, conduct, interleave
from scenarios.spike import BROWSE_SHARE, FLASH_SHARE, stage_specs

BROWSE_PAUSE_S = (0.1, 0.25)
FLASH_PAUSE_S = (0.25, 0.45)


class Shape(StagedShape):
    pass


class SpikeUser(LoopingUser):
    def __init__(self, environment):
        super().__init__(environment)
        self.rng = random.Random(f"{current.settings['seed']}:{getattr(current, 'index', 0)}:{self.index}")
        roles = interleave({"browse": BROWSE_SHARE, "flash": FLASH_SHARE}, len(current.fixture["customers"]))
        self._kind = roles[self.index]

    def journey(self):
        if self._kind == "browse":
            self._browse()
        else:
            self._flash()

    def _browse(self):
        pair = current.pairs["browse"]
        deadline = time.time() + min(current.settings["window_s"], current.settings["request_timeout_s"] * 2)
        result = self.customer.ask(contract.list_store(pair), deadline)
        current.recorder.write({
            "kind": "journey", "role": "browse", "customer": self.customer.id,
            "outcome": result.kind, "code": result.code, "waited_s": result.waited_s,
        })
        gevent.sleep(self.rng.uniform(*BROWSE_PAUSE_S))

    def _flash(self):
        pair = current.pairs["flash"]
        timeout = min(current.settings["window_s"], current.settings["request_timeout_s"] * 2)
        deadline = time.time() + timeout
        reserved = self.customer.ask(contract.reserve(pair, key=str(uuid.uuid4())), deadline)
        if reserved.kind != "ok":
            current.recorder.write({
                "kind": "journey", "role": "flash", "customer": self.customer.id,
                "outcome": reserved.kind, "code": reserved.code, "waited_s": reserved.waited_s,
            })
            gevent.sleep(self.rng.uniform(*FLASH_PAUSE_S))
            return

        res_id = reserved.body["reservation_id"]
        cancel_deadline = max(deadline, time.time() + current.settings["request_timeout_s"] * 2)
        cancelled = self.customer.ask(contract.cancel(res_id, role="flash"), cancel_deadline)
        outcome = "released" if cancelled.kind == "ok" else f"cancel_{cancelled.kind}"
        current.recorder.write({
            "kind": "journey", "role": "flash", "customer": self.customer.id,
            "outcome": outcome, "code": cancelled.code, "reservation_id": res_id, "waited_s": reserved.waited_s,
        })
        gevent.sleep(self.rng.uniform(*FLASH_PAUSE_S))


@on_start
def run():
    stages = [Stage(**spec) for spec in stage_specs(current.settings["users"], current.settings["duration_s"])]
    conduct(stages)
