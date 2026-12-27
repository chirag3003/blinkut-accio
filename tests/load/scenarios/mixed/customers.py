"""A customer keeps to one kind of journey: browse, reserve and give up, or buy.

The seed decides every choice and pause, customer by customer.
"""

import time
import uuid
from collections import defaultdict

import gevent

from common import contract, purchase
from common.runtime import current, on_start
from common.stages import LoopingUser, StagedShape, conduct, interleave, quarters
from scenarios.mixed import WEIGHTS

PAUSE_S = (0.5, 2.0)
KINDS = interleave(WEIGHTS, current.settings["users"])
# Customer index -> pairs where a purchase of theirs has no outcome. They buy
# nothing there again, which would join that order or be refused.
_open_purchases = defaultdict(set)


class Shape(StagedShape):
    pass


class Shopper(LoopingUser):
    def journey(self):
        kind = KINDS[self.index]
        pair = self.choose(kind)
        deadline = time.time() + current.settings["window_s"]
        found = self.shop(kind, pair, deadline)
        current.recorder.write({"kind": "journey", "role": pair["role"], "customer": self.customer.id,
                                "customer_kind": kind, **found})
        self.pause()

    def choose(self, kind):
        flash, *others = [p for p in current.fixture["pairs"] if p["role"] not in _open_purchases[self.index]] \
            or current.fixture["pairs"]
        if kind == "browse":
            return self.rng.choice([flash, *others])
        return flash if not others or self.rng.random() < 0.5 else self.rng.choice(others)

    def pause(self):
        gevent.sleep(self.rng.uniform(*PAUSE_S))

    def shop(self, kind, pair, deadline):
        """Returns what the journey record says of it."""
        listing = self.customer.ask(contract.list_store(pair), deadline)
        if listing.kind != "ok" or kind == "browse":
            return {"outcome": "browsed" if listing.kind == "ok" else listing.kind, "code": listing.code}
        self.pause()
        reserved = self.customer.ask(contract.reserve(pair, key=str(uuid.uuid4())), deadline)
        if reserved.kind != "ok":  # Nothing left ends the journey.
            return {"outcome": reserved.kind, "code": reserved.code, "waited_s": reserved.waited_s}
        reservation = reserved.body["reservation_id"]
        cancel = contract.cancel(reservation, role=pair["role"])
        if kind == "reserve":
            self.pause()
            released = self.customer.ask(cancel, deadline)
            return {"outcome": "released" if released.kind == "ok" else released.kind, "code": released.code,
                    "reservation_id": reservation, "waited_s": reserved.waited_s}
        found = purchase.pay(self.customer, reservation, deadline, rng=self.rng)
        if found["outcome"] == "payment_failed":
            self.customer.ask(cancel, deadline)
        elif found["outcome"] != "confirmed":
            _open_purchases[self.index].add(pair["role"])
        return {"reservation_id": reservation, "waited_s": reserved.waited_s, **found}


@on_start
def run():
    conduct(quarters(current.settings["users"], current.settings["duration_s"]))
