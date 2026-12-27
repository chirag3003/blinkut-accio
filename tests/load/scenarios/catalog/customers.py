"""Explicit-store catalog readers: cold pass, warmup pass, then four warm stages (10/25/50/100%)."""

import random
import socket
import time

import gevent

from common import contract
from common.runtime import current, on_start
from common.stages import LoopingUser, StagedShape, conduct, quarters

PAUSE_S = (0.05, 0.15)


class Shape(StagedShape):
    pass


class Browser(LoopingUser):
    def __init__(self, environment):
        super().__init__(environment)
        self._worker = getattr(current, "index", 0)
        self.rng = random.Random(f"{current.settings['seed']}:{self._worker}:{self.index}")
        self._pairs = current.fixture["pairs"]
        self._cycle = 0

    def journey(self):
        pair = self._pairs[(self.index + self._worker + self._cycle) % len(self._pairs)]
        self._cycle += 1
        deadline = time.time() + min(current.settings["window_s"], current.settings["request_timeout_s"] * 2)
        result = self.customer.ask(contract.list_store(pair, cache_window="warm"), deadline)
        current.recorder.write({
            "kind": "journey", "role": pair["role"], "customer": self.customer.id,
            "outcome": result.kind, "code": result.code, "waited_s": result.waited_s, "cache_window": "warm",
        })
        gevent.sleep(self.rng.uniform(*PAUSE_S))


def _source_ip_count():
    try:
        addrs = {info[4][0] for info in socket.getaddrinfo(socket.gethostname(), None)
                 if not info[4][0].startswith("127.") and info[4][0] != "::1"}
    except OSError:
        addrs = set()
    return max(1, len(addrs))


def cold_and_warmup():
    """Reads every unread store once for the cold cache window, then warms the cache before measured stages."""
    if getattr(current, "index", 0) != 0:
        return
    current.recorder.write({"kind": "fact", "name": "source_ips", "value": _source_ip_count()})
    guest = current.customer({"id": "guest-cold", "token": ""}, current.new_session())
    pairs = current.fixture["pairs"]
    timeout_s = current.settings["request_timeout_s"] * 2

    current.recorder.phase = "cold"
    current.recorder.stage = "cold"
    opened_at, began = time.time(), time.monotonic()
    for pair in pairs:
        result = guest.ask(contract.list_store(pair, cache_window="cold"), time.time() + timeout_s)
        current.recorder.write({
            "kind": "journey", "role": pair["role"], "customer": guest.id,
            "outcome": result.kind, "code": result.code, "waited_s": result.waited_s, "cache_window": "cold",
        })
    current.recorder.write({
        "kind": "fact", "name": "cold_window",
        "value": {"opened_at": opened_at, "seconds": max(time.monotonic() - began, 0.001), "stores": len(pairs)},
    })

    current.recorder.phase = "warmup"
    current.recorder.stage = "warmup"
    for pair in pairs:
        guest.ask(contract.list_store(pair, cache_window="warmup"), time.time() + timeout_s)


@on_start
def run():
    conduct(quarters(current.settings["users"], current.settings["duration_s"]), before=cold_and_warmup)
