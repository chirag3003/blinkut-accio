"""Customers that repeat journeys, and load that changes in stages (Flow 10 §10.2).

Imported only by a scenario's customers.py, like common.runtime. With several
workers each runs the stages for its share of the customers.
"""

import random
import time
from collections import deque
from dataclasses import dataclass

import gevent
from gevent.event import Event
from locust import task
from locust.contrib.fasthttp import FastHttpUser
from locust.exception import StopUser
from locust.shape import LoadTestShape

from common.runtime import current


@dataclass(frozen=True)
class Stage:
    name: str
    users: int  # Customers at once.
    seconds: float  # Including the ramp.
    ramp_s: float = 0.0  # To get there from the stage before.
    measured: bool = True  # A warm-up is not, and can only come first.


def share(peak, fraction):
    return max(1, round(peak * fraction))


def quarters(peak, duration_s):
    """Four equal stages at 10, 25, 50 and 100%, each ramping in its first quarter."""
    each = duration_s / 4
    return [Stage(f"{percent}%", share(peak, percent / 100), each, each / 4) for percent in (10, 25, 50, 100)]


def constant(peak, duration_s, warmup_s=0):
    """The whole peak throughout, after an unmeasured ramp if one is given."""
    warmup = [Stage("warmup", peak, warmup_s, warmup_s, measured=False)] if warmup_s else []
    return [*warmup, Stage("steady", peak, duration_s)]


def interleave(weights, count):
    """count names of {name: weight}, in an order whose every leading part keeps
    the weights, so that a low stage has the same mix as the peak."""
    total, given, names = sum(weights.values()), dict.fromkeys(weights, 0), []
    for number in range(1, count + 1):
        name = max(weights, key=lambda n: weights[n] * number - given[n] * total)
        given[name] += 1
        names.append(name)
    return names


_target = (0, 1)  # Customers and spawn rate that Locust is asked for.
_busy = 0  # Journeys under way.
_draining = False
_never = Event()
# (index, credentials, rng) of the customers that no Locust user holds. One
# whose user is stopped by a ramp down is handed to a later one.
_idle = deque((i, c, random.Random(f"{current.settings['seed']}:{current.index}:{i}"))
              for i, c in enumerate(current.fixture["customers"]))


class StagedShape(LoadTestShape):
    """Subclass it in customers.py, so that Locust finds it."""

    abstract = True

    def tick(self):
        return _target


class LoopingUser(FastHttpUser):
    """One customer of the fixture, who makes journey after journey until the
    stages are over. index is their place in this worker's share, and rng their
    own."""

    abstract = True
    insecure = False
    max_retries = 0  # A hidden retry would not be counted.

    def __init__(self, environment):
        self.connection_timeout = self.network_timeout = current.settings["request_timeout_s"]
        super().__init__(environment)
        self._lent = _idle.popleft()
        self.index, credentials, self.rng = self._lent
        self.customer = current.customer(credentials, self.client)

    def on_stop(self):
        _idle.append(self._lent)

    def journey(self):
        raise NotImplementedError

    @task
    def live(self):
        global _busy
        if _draining:
            _never.wait()  # No new journeys. The end of the run stops this user.
        _busy += 1
        try:
            self.journey()
        except StopUser:
            raise
        except Exception as error:
            current.fault(error)
            gevent.sleep(1)
        finally:
            _busy -= 1


def conduct(stages, before=None, afterwards=None):
    """Runs the stages together with the other workers, lets journeys under way
    finish and ends the process.

    before() runs ahead of the first stage, and afterwards() on one worker once
    all have drained, both outside the measured window. Each attempt carries the
    name of its stage, with " ramp" while the number of customers is still being
    changed.
    """
    global _target, _draining
    runner, recorder = current.environment.runner, current.recorder
    drain_s = current.settings["drain_s"]
    current.environment.stop_timeout = drain_s  # A ramp down lets journeys finish.
    if before:
        before()
    if not current.start_together(len(current.fixture["customers"])):
        current.end()  # A worker is missing, so nothing is measured.
        return
    opened_at, began, users = None, None, 0
    for stage in stages:
        if stage.measured and began is None:
            current.environment.stats.reset_all()
            opened_at, began = time.time(), time.monotonic()
        started, start, change = time.monotonic(), time.time(), abs(stage.users - users)
        users = stage.users
        recorder.phase = "measured" if stage.measured else "warmup"
        recorder.stage = f"{stage.name} ramp" if stage.ramp_s else stage.name
        _target = (users, max(change / stage.ramp_s if stage.ramp_s else change, 1))
        reached = _hold(started + stage.ramp_s, users)
        recorder.stage, plateau_from = stage.name, time.time()
        later = _hold(started + stage.seconds, users)
        reached = reached or later
        recorder.write({
            "kind": "stage", "name": stage.name, "measured": stage.measured, "target": users,
            "from": start, "plateau_from": plateau_from, "to": time.time(),
            "reached_at": reached, "users_at_end": runner.user_count,  # None: the ramp target was missed.
        })
    _draining, recorder.phase = True, "drain"
    if began is not None:
        recorder.write({"kind": "window", "opened_at": opened_at, "seconds": time.monotonic() - began})
    deadline = time.monotonic() + drain_s
    while _busy and time.monotonic() < deadline:
        gevent.sleep(0.1)
    recorder.write({"kind": "fact", "name": "unfinished_journeys", "value": _busy})
    recorder.phase = "after"
    if current.drained() and afterwards:
        afterwards()
    current.environment.stop_timeout = None
    current.end()


def _hold(until, users):
    """Waits until that monotonic time. Returns when, by the wall clock, the number
    of customers was first as asked, or None."""
    reached = None
    while True:
        if reached is None and current.environment.runner.user_count == users:
            reached = time.time()
        left = until - time.monotonic()
        if left <= 0:
            return reached
        gevent.sleep(min(left, 0.25))
