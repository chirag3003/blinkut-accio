"""The Locust side of a run: transport, customers, the barrier and the clock.

Imported only inside a generator process, because Locust patches the standard
library on import.
"""

import logging
import os
import platform
import random
import time
from functools import partial
from importlib.metadata import version

import gevent
from gevent.event import Event
from locust import events, task
from locust.contrib.fasthttp import FastHttpSession, FastHttpUser
from locust.exception import StopUser

from common import resources
from common.client import Customer
from common.cluster import Link
from common.recorder import Recorder
from common.transport import exchange

log = logging.getLogger(__name__)


class Run:
    """One generator process's share of a run."""

    def __init__(self, link):
        self.link, self.index = link, link.index  # Which worker this is, from 0.
        self.settings = link.settings  # users counts this worker's share only.
        self.fixture = credentials = link.fixture
        random.seed(self.settings["seed"] + link.index)
        self.pairs = {p["role"]: p for p in credentials["pairs"]}
        self.recorder = Recorder(link)
        self.environment = None
        self._customers = iter(credentials["customers"])
        self._expected = len(credentials["customers"])
        self._ready = self._finished = 0
        self._all_ready, self._opened, self._all_finished = Event(), Event(), Event()
        self._sampler, self._watcher = resources.Sampler(), None
        self.recorder.write({
            "kind": "worker", "index": link.index, "customers": self._expected, "clock_offset_s": link.clock_offset_s,
            "system": platform.platform(), "python": platform.python_version(), "locust": version("locust"), **resources.machine(),
        })

    def next_customer(self, session):
        return self.customer(next(self._customers), session)

    def customer(self, credentials, session):
        return Customer(credentials["id"], credentials["token"], partial(exchange, session), self.recorder.attempt)

    def new_session(self):
        """A connection for work that belongs to no Locust user."""
        limit = self.settings["request_timeout_s"]
        return FastHttpSession(self.settings["host"], events.request, None, insecure=False, max_retries=0,
                               connection_timeout=limit, network_timeout=limit)

    def wait_for_start(self):
        """The barrier. Returns when every customer is ready."""
        self._ready += 1
        if self._ready == self._expected:
            self._all_ready.set()
        self._opened.wait()

    def finish(self):
        self._finished += 1
        if self._finished == self._expected:
            self._all_finished.set()

    def start_together(self, ready):
        """Reports this worker ready and waits for the others. False if one is missing."""
        return self.link.await_start(ready, self.settings["barrier_timeout_s"])

    def drained(self):
        """Reports the measured work done. True on the one worker that goes on to
        what must follow everybody's work, once all have drained."""
        limit = sum(self.settings[name] for name in ("window_s", "drain_s", "request_timeout_s"))
        return self.link.drained(limit + self.settings.get("duration_s", 0))

    def watch(self):
        """Samples every second until the end, whoever conducts the run."""
        self._watcher = gevent.spawn(self._watch)

    def conduct(self, window_s, drain_s, afterwards=lambda: None):
        """Opens the barrier with the other workers, measures until everybody has
        finished or the window is over, lets work in flight drain and ends the
        process. afterwards() runs on one worker, after all have drained."""
        began, limit = time.monotonic(), self.settings["barrier_timeout_s"]
        opened = self._all_ready.wait(limit) and self.start_together(self._ready)
        self.recorder.write({"kind": "barrier", "expected": self._expected, "ready": self._ready, "opened": opened,
                             "spawn_s": time.monotonic() - began, "at": time.time()})
        if opened:
            self.environment.stats.reset_all()
            self._sample()
            self.recorder.phase = "measured"
            opened_at, began = time.time(), time.monotonic()
            self._opened.set()
            self._all_finished.wait(window_s)
            seconds = time.monotonic() - began
            self._sample()
            self.recorder.phase = "drain"
            self.recorder.write({"kind": "window", "opened_at": opened_at, "seconds": seconds})
            self._all_finished.wait(drain_s)
            self.recorder.phase = "after"
            if self.drained():
                afterwards()
        self.end()

    def _watch(self):
        """Samples every second. A late wake-up shows a generator that cannot keep up."""
        while True:
            before = time.monotonic()
            gevent.sleep(1)
            self._sample(lag_ms=max(time.monotonic() - before - 1, 0) * 1000)

    def _sample(self, lag_ms=None):
        """One record of what was used since the previous one, in the phase it covers."""
        self.recorder.write({"kind": "resources", "worker": self.link.index, "phase": self.recorder.phase,
                             "users": self.environment.runner.user_count, "lag_ms": lag_ms, **self._sampler.sample()})

    def fault(self, error):
        """A defect of the generator itself. It leaves the run inconclusive."""
        log.exception("generator fault")
        self.recorder.write({"kind": "fault", "error": repr(error)[:200]})

    def end(self):
        runner = self.environment.runner
        # Only the customers for now: stop() also kills a load shape, which is all that
        # Locust's main greenlet waits for, so it would exit before the shard is delivered.
        runner.stop_users(runner.user_classes_count)
        if self._watcher:
            self._watcher.kill()  # Nobody writes to the shard after this.
        self.recorder.finish()
        runner.stop()
        if self.environment.web_ui:
            self.environment.web_ui.stop()
        # Failed requests are evidence for the report, not a failure to run.
        self.environment.process_exit_code = 0
        self.environment.runner.quit()


class OneJourneyUser(FastHttpUser):
    """A customer with one journey, who is not replaced afterwards."""

    abstract = True
    insecure = False
    max_retries = 0  # A hidden retry would not be counted.

    def __init__(self, environment):
        limit = current.settings["request_timeout_s"]
        self.connection_timeout = self.network_timeout = limit
        super().__init__(environment)
        self.customer = current.next_customer(self.client)

    def live(self):
        raise NotImplementedError

    @task
    def journey(self):
        current.wait_for_start()
        try:
            self.live()
        except Exception as error:
            current.fault(error)
        current.finish()
        raise StopUser


def _open_run():
    """Settings and tokens arrive from the coordinator, so tokens are never on disk."""
    host, port = os.environ["LOAD_COORDINATOR"].rsplit(":", 1)
    return Run(Link((host, int(port)), os.environ["LOAD_KEY"], float(os.environ["LOAD_JOIN_WAIT_S"])))


current = _open_run()


@events.init.add_listener
def _apply_share(environment, **_):
    """A worker learns its host and its number of customers only when it joins."""
    options, users = environment.parsed_options, current.settings["users"]
    environment.host = current.settings["host"]
    options.num_users = options.spawn_rate = users


def on_start(conductor):
    """Calls conductor() in the background once the test starts."""

    def conducted():
        try:
            conductor()
        except Exception as error:
            current.fault(error)
            current.end()

    @events.test_start.add_listener
    def start(environment, **_):
        current.environment = environment
        current.watch()
        gevent.spawn(conducted)
