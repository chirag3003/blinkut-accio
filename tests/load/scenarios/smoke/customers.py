"""Browse, reserve, check out and follow the order until it is confirmed."""

import random
import time
import uuid

import gevent

from common import contract
from common.runtime import OneJourneyUser, current, on_start

POLL_S = (2.0, 2.5)  # Flow 10 §10.6: about every 2 s, with jitter.
PROJECTED_WITHIN_S = 30


class Purchaser(OneJourneyUser):
    def live(self):
        settings, pair = current.settings, current.pairs["purchase"]
        deadline = time.time() + settings["duration_s"] + settings["drain_s"]
        ids = {}
        outcome, code = self.purchase(pair, deadline, ids)
        current.recorder.write({"kind": "journey", "role": pair["role"], "customer": self.customer.id,
                                "outcome": outcome, "code": code, **ids})

    def purchase(self, pair, deadline, ids):
        """Returns (outcome, code), where a step that fails ends the journey."""
        listing = self.customer.ask(contract.list_store(pair, opening=True), deadline)
        if listing.kind != "ok":
            return listing.kind, listing.code
        reserved = self.customer.ask(contract.reserve(pair, key=str(uuid.uuid4())), deadline)
        ids["waited_s"] = reserved.waited_s
        if reserved.kind != "ok":
            return reserved.kind, reserved.code
        ids["reservation_id"] = reservation = reserved.body["reservation_id"]
        order = self.customer.ask(contract.checkout(reservation, key=str(uuid.uuid4())), deadline)
        if order.kind != "ok":
            return order.kind, order.code
        ids["order_id"] = order.body["id"]
        while time.time() < deadline:
            gevent.sleep(random.uniform(*POLL_S))
            polled = self.customer.ask(contract.poll_order(order.body["id"], reservation), deadline)
            if polled.kind == "broken":
                return polled.kind, polled.code
            if polled.kind == "ok" and polled.body["status"] not in ("PROCESSING", "PENDING"):
                return polled.body["status"].lower(), ""
        return "unconfirmed", ""


def check_projection():
    """Catalog must show that the last unit is gone."""
    guest = current.customer({"id": "guest", "token": ""}, current.new_session())
    pair, seen, deadline = current.pairs["purchase"], None, time.time() + PROJECTED_WITHIN_S
    while seen != "OUT_OF_STOCK" and time.time() < deadline:
        listing = guest.ask(contract.list_store(pair), deadline)
        seen = contract.product_in(listing.body, pair).get("availability") if listing.kind == "ok" else None
        gevent.sleep(0.5)
    current.recorder.write({"kind": "fact", "name": "final_availability", "value": seen})


@on_start
def conduct():
    current.recorder.stage = "purchase"
    current.conduct(current.settings["duration_s"], current.settings["drain_s"], check_projection)
