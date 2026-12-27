"""Every customer pays for one reservation after another, each made just in time.

The first wave is prepared before the measured window and each later one when
its customer is about to pay. Preparation is recorded apart from the checkout.
"""

import time
import uuid
from collections import Counter

import gevent
from gevent.pool import Pool

from common import contract, purchase
from common.runtime import current, on_start
from common.stages import LoopingUser, StagedShape, conduct, constant

WAVE_AT_ONCE = 50  # Customers preparing together before the first stage.
_first = {}  # Customer ID -> the reservation made for them before timing.
_waves = Counter()


def prepare(customer, deadline):
    """Returns the reservation, or None."""
    pair = current.pairs["purchase"]
    reserved = customer.ask(contract.reserve(pair, key=str(uuid.uuid4()), phase="preparation"), deadline)
    return reserved.body["reservation_id"] if reserved.kind == "ok" else None


def first_wave():
    def one(credentials):
        customer = current.customer(credentials, current.new_session())
        _first[customer.id] = prepare(customer, time.time() + current.settings["window_s"])

    Pool(WAVE_AT_ONCE).map(one, current.fixture["customers"])


class Shape(StagedShape):
    pass


class Buyer(LoopingUser):
    def journey(self):
        deadline = time.time() + current.settings["window_s"]
        reservation = _first.pop(self.customer.id, None) or prepare(self.customer, deadline)
        if reservation is None:
            gevent.sleep(1)  # Nothing to pay for. Do not ask again at once.
            return
        _waves[self.customer.id] += 1
        found = purchase.pay(self.customer, reservation, deadline, rng=self.rng)
        current.recorder.write({"kind": "journey", "role": "purchase", "customer": self.customer.id,
                                "reservation_id": reservation, "wave": _waves[self.customer.id], **found})
        if found["outcome"] == "payment_failed":  # Give the unit back and start afresh.
            self.customer.ask(contract.cancel(reservation, role="purchase"), deadline)


@on_start
def run():
    settings = current.settings
    conduct(constant(settings["users"], settings["duration_s"]), before=first_wave)
