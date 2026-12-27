"""The Locust side of a run: transport, customers, the barrier and the clock.

Imported only inside a generator process, because Locust patches the standard
library on import.
"""

import json
import logging
import os
import random
import time
from functools import partial
from pathlib import Path

import gevent
from gevent.event import Event
from locust import events, task
from locust.contrib.fasthttp import FastHttpSession, FastHttpUser
from locust.exception import StopUser

from common.client import Customer
from common.recorder import Recorder
from common.transport import exchange

log = logging.getLogger(__name__)


class Run:
    """One generator process's share of a run."""

    def __init__(self, directory, credentials):
        directory = Path(directory)
        self.settings = json.loads((directory / "settings.json").read_text())
        random.seed(self.settings["seed"])
        self.fixture = credentials
        self.pairs = {p["role"]: p for p in credentials["pairs"]}
        self.recorder = Recorder(directory / "shard-local.jsonl")
        self.environment = None
        self._customers = iter(credentials["customers"])
        self._expected = len(credentials["customers"])
        self._ready = self._finished = 0
        self._all_ready, self._opened, self._all_finished = Event(), Event(), Event()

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

    def conduct(self, window_s, drain_s, afterwards=lambda: None):
        """Opens the barrier, measures until everybody has finished or the window
        is over, lets work in flight drain and ends the process."""
        opened = self._all_ready.wait(self.settings["barrier_timeout_s"])
        self.recorder.write({"kind": "barrier", "expected": self._expected, "ready": self._ready, "opened": opened, "at": time.time()})
        if opened:
            self.environment.stats.reset_all()
            self.recorder.phase = "measured"
            opened_at, began = time.time(), time.monotonic()
            self._opened.set()
            self._all_finished.wait(window_s)
            self.recorder.phase = "drain"
            self.recorder.write({"kind": "window", "opened_at": opened_at, "seconds": time.monotonic() - began})
            self._all_finished.wait(drain_s)
            self.recorder.phase = "after"
            afterwards()
        self.end()

    def fault(self, error):
        """A defect of the generator itself. It leaves the run inconclusive."""
        log.exception("generator fault")
        self.recorder.write({"kind": "fault", "error": repr(error)[:200]})

    def end(self):
        self.environment.runner.stop()  # Nobody writes to the shard after this.
        self.recorder.finish()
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
    """Tokens arrive on a pipe, so they are never on disk or in the environment."""
    with os.fdopen(int(os.environ["LOAD_CREDENTIALS_FD"])) as pipe:
        credentials = json.load(pipe)
    return Run(os.environ["LOAD_DIRECTORY"], credentials)


current = _open_run()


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
        gevent.spawn(conducted)
