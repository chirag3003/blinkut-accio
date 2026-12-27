"""One purchase of a reserved unit: initiate with one key and poll until there
is an outcome (Flow 10 §10.6). The clock and sleep are given, as in client."""

import random
import time
import uuid

from common import contract
from common.money import OPEN

POLL_S = (2.0, 2.5)  # About every 2 s, with jitter.


def pay(customer, reservation, deadline, *, rng=random, clock=time.time, sleep=time.sleep, timer=time.monotonic):
    """Returns what the journey record says of it. outcome is the order's status
    in lower case, what initiation ended in, or "unconfirmed" at the deadline.
    A payment is never retried with a new key."""
    began = timer()
    found = {"outcome": "", "code": "", "order_id": None, "confirmation_s": None}
    started = customer.ask(contract.checkout(reservation, key=str(uuid.uuid4())), deadline)
    if started.kind != "ok":
        return found | {"outcome": started.kind, "code": started.code}
    found["order_id"] = order = started.body["id"]
    status = started.body["status"]
    while status in OPEN and clock() < deadline:
        sleep(rng.uniform(*POLL_S))
        polled = customer.ask(contract.poll_order(order, reservation), deadline)
        if polled.kind == "broken":
            return found | {"outcome": polled.kind, "code": polled.code}
        if polled.kind == "ok":
            status = polled.body["status"]
    if status in OPEN:
        return found | {"outcome": "unconfirmed"}
    if status == "CONFIRMED":
        found["confirmation_s"] = timer() - began
    return found | {"outcome": status.lower()}
