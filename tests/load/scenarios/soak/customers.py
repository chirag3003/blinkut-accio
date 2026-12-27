"""Steady browsing, reserve/cancel cycles and bounded checkout with zero-stock cohort renewal."""

import random
import resource
import sys
import time
import uuid

import gevent
from gevent.event import Event

from common import contract, fixtures
from common.runtime import current, on_start
from common.stages import LoopingUser, StagedShape, conduct, constant, interleave
from scenarios.soak import WEIGHTS, rotation_schedule, token_lifetime, warmup_seconds

BROWSE_PAUSE_S = (0.15, 0.35)
CYCLE_PAUSE_S = (0.35, 0.65)
CHECKOUT_PAUSE_S = (3.0, 6.0)
POLL_S = (2.0, 2.5)  # Flow 10 §10.6: about every 2 s with jitter.

_stop_bg = Event()
_bg_greenlets = []
_cohorts = {}  # cohort_num -> (list[{"id", "token"}], expires_at)
_latest_cohort = 0
_min_remaining_s = 60.0
_in_flight_orders = 0


def _rss_mb():
    try:
        with open("/proc/self/statm", encoding="utf-8") as f:
            pages = int(f.read().split()[1])
        return round(pages * 4096 / (1024 * 1024), 2)
    except OSError:
        usage = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return round(usage / (1024 * 1024 if sys.platform == "darwin" else 1024), 2)


def _init_cohort_zero():
    global _latest_cohort, _min_remaining_s
    customers = current.fixture["customers"]
    exp, ttl = token_lifetime(customers[0]["token"]) if customers else (time.time() + 900.0, 900.0)
    _cohorts[0] = (customers, exp)
    _latest_cohort = 0
    rotate_every, _min_remaining_s = rotation_schedule(ttl, current.settings["duration_s"])
    return rotate_every, exp


def _make_customer(creds, session):
    return current.customer(creds, session)


class Shape(StagedShape):
    pass


class SoakUser(LoopingUser):
    def __init__(self, environment):
        super().__init__(environment)
        self.rng = random.Random(f"{current.settings['seed']}:{getattr(current, 'index', 0)}:{self.index}")
        roles = interleave(WEIGHTS, len(current.fixture["customers"]))
        self._kind = roles[self.index]
        self._cohort = 0
        _, self._expires_at = _cohorts.get(0, ([], time.time() + 900.0))

    def _maybe_rotate_between_journeys(self):
        """Swaps identity ONLY between journeys, never mid-order."""
        if _latest_cohort > self._cohort and _latest_cohort in _cohorts:
            creds_list, exp = _cohorts[_latest_cohort]
            if self.index < len(creds_list):
                self.customer = _make_customer(creds_list[self.index], self.client)
                self._cohort = _latest_cohort
                self._expires_at = exp

    def journey(self):
        if self._kind == "browse":
            self._browse()
            return

        self._maybe_rotate_between_journeys()
        if self._expires_at - time.time() < _min_remaining_s:
            # Never start a journey without sufficient remaining token lifetime.
            gevent.sleep(0.5)
            return

        # Freeze identity for this entire journey so mid-run cohort renewal never switches mid-order.
        customer, cohort = self.customer, self._cohort
        if self._kind == "cycle":
            self._cycle(customer, cohort)
        else:
            self._checkout(customer, cohort)

    def _browse(self):
        pair = current.pairs["browse"]
        deadline = time.time() + min(current.settings["window_s"], current.settings["request_timeout_s"] * 2)
        result = self.customer.ask(contract.list_store(pair), deadline)
        current.recorder.write({
            "kind": "journey", "role": "browse", "customer": self.customer.id,
            "outcome": result.kind, "code": result.code, "waited_s": result.waited_s,
        })
        gevent.sleep(self.rng.uniform(*BROWSE_PAUSE_S))

    def _cycle(self, customer, cohort):
        pair = current.pairs["cycle"]
        deadline = time.time() + min(current.settings["window_s"], current.settings["request_timeout_s"] * 2)
        reserved = customer.ask(contract.reserve(pair, key=str(uuid.uuid4()), cohort=cohort), deadline)
        if reserved.kind != "ok":
            current.recorder.write({
                "kind": "journey", "role": "cycle", "customer": customer.id, "cohort": cohort,
                "outcome": reserved.kind, "code": reserved.code, "waited_s": reserved.waited_s,
            })
            gevent.sleep(self.rng.uniform(*CYCLE_PAUSE_S))
            return

        res_id = reserved.body["reservation_id"]
        cancel_deadline = max(deadline, time.time() + current.settings["request_timeout_s"] * 2)
        cancelled = customer.ask(contract.cancel(res_id, role="cycle", cohort=cohort), cancel_deadline)
        outcome = "released" if cancelled.kind == "ok" else f"cancel_{cancelled.kind}"
        current.recorder.write({
            "kind": "journey", "role": "cycle", "customer": customer.id, "cohort": cohort,
            "outcome": outcome, "code": cancelled.code, "reservation_id": res_id, "waited_s": reserved.waited_s,
        })
        gevent.sleep(self.rng.uniform(*CYCLE_PAUSE_S))

    def _checkout(self, customer, cohort):
        global _in_flight_orders
        pair = current.pairs["checkout"]
        flow_id = str(uuid.uuid4())
        reserve_deadline = time.time() + min(current.settings["window_s"], current.settings["request_timeout_s"] * 2)
        reserved = customer.ask(contract.reserve(pair, key=str(uuid.uuid4()), checkout_flow=flow_id, cohort=cohort), reserve_deadline)
        if reserved.kind != "ok":
            current.recorder.write({
                "kind": "journey", "role": "checkout", "customer": customer.id, "cohort": cohort,
                "checkout_flow": flow_id, "outcome": reserved.kind, "code": reserved.code, "waited_s": reserved.waited_s,
            })
            gevent.sleep(self.rng.uniform(*CHECKOUT_PAUSE_S))
            return

        res_id = reserved.body["reservation_id"]
        order_deadline = time.time() + min(current.settings["window_s"], current.settings["drain_s"])
        checkout_started = time.monotonic()
        _in_flight_orders += 1
        try:
            order = customer.ask(
                contract.checkout(res_id, key=str(uuid.uuid4()), role="checkout", checkout_flow=flow_id, cohort=cohort),
                order_deadline,
            )
            if order.kind != "ok":
                if order.kind not in ("unknown", "conflict", "broken"):
                    # Release reservation only when checkout definitely never started.
                    customer.ask(contract.cancel(res_id, role="checkout", checkout_flow=flow_id, cohort=cohort),
                                 time.time() + current.settings["request_timeout_s"] * 2)
                current.recorder.write({
                    "kind": "journey", "role": "checkout", "customer": customer.id, "cohort": cohort,
                    "checkout_flow": flow_id, "outcome": order.kind, "code": order.code,
                    "reservation_id": res_id, "waited_s": reserved.waited_s,
                })
                return

            order_id = order.body["id"]
            status = order.body["status"]
            while status in ("PROCESSING", "PENDING") and time.time() < order_deadline:
                gevent.sleep(self.rng.uniform(*POLL_S))
                polled = customer.ask(
                    contract.poll_order(order_id, res_id, role="checkout", checkout_flow=flow_id, order_id=order_id, cohort=cohort),
                    order_deadline,
                )
                if polled.kind == "broken":
                    current.recorder.write({
                        "kind": "journey", "role": "checkout", "customer": customer.id, "cohort": cohort,
                        "checkout_flow": flow_id, "outcome": "broken", "code": polled.code,
                        "reservation_id": res_id, "order_id": order_id, "waited_s": reserved.waited_s,
                    })
                    return
                if polled.kind == "ok":
                    status = polled.body["status"]

            if status in ("PROCESSING", "PENDING"):
                outcome = "unconfirmed"
            else:
                outcome = status.lower()
                if status == "PAYMENT_FAILED":
                    customer.ask(contract.cancel(res_id, role="checkout", checkout_flow=flow_id, cohort=cohort),
                                 time.time() + current.settings["request_timeout_s"] * 2)

            record = {
                "kind": "journey", "role": "checkout", "customer": customer.id, "cohort": cohort,
                "checkout_flow": flow_id, "outcome": outcome, "code": "",
                "reservation_id": res_id, "order_id": order_id, "waited_s": reserved.waited_s,
            }
            if outcome == "confirmed":
                record["confirmation_s"] = round(time.monotonic() - checkout_started, 3)
            current.recorder.write(record)
        finally:
            _in_flight_orders -= 1
        gevent.sleep(self.rng.uniform(*CHECKOUT_PAUSE_S))


def _sleep_until(deadline):
    while not _stop_bg.is_set() and current.recorder.phase not in ("drain", "after"):
        left = deadline - time.monotonic()
        if left <= 0:
            return True
        gevent.sleep(min(left, 0.5))
    return False


def _renew_loop(rotate_every_s, initial_exp):
    """Issues fresh zero-stock token cohorts before expiry, completely outside measured HTTP stats."""
    global _latest_cohort
    api = fixtures.Api(current.settings["host"])
    run_id = current.settings["run_id"]
    worker = getattr(current, "index", 0)
    count = len(current.fixture["customers"])
    prev_exp = initial_exp
    cohort = 0

    while True:
        if not _sleep_until(time.monotonic() + rotate_every_s):
            return
        cohort += 1
        try:
            fresh = fixtures.seed_pair(api, f"load-{run_id}-soak-w{worker}-tok-{cohort}", f"load-{run_id}-soak-tok", 0, count)
        except fixtures.SetupError as error:
            current.fault(error)
            return
        if _stop_bg.is_set() or current.recorder.phase in ("drain", "after"):
            return
        new_exp, _ = token_lifetime(fresh[0]["token"])
        now = time.time()
        _cohorts[cohort] = (fresh, new_exp)
        _latest_cohort = cohort
        current.recorder.write({
            "kind": "fact", "name": "cohort_renewal",
            "value": {
                "cohort": cohort, "at": now, "customers": len(fresh),
                "expires_at": new_exp, "remaining_before_s": round(prev_exp - now, 2),
            },
        })
        prev_exp = new_exp


def _sample_loop():
    """Periodically records backlog and generator memory over the measured steady window."""
    duration_s = current.settings["duration_s"]
    interval_s = min(15.0, max(5.0, duration_s / 8.0))
    while not _stop_bg.is_set() and current.recorder.phase != "measured":
        if current.recorder.phase in ("drain", "after"):
            return
        gevent.sleep(0.2)

    started = time.monotonic()

    def record_sample():
        current.recorder.write({
            "kind": "fact", "name": "soak_sample",
            "value": {
                "worker": getattr(current, "index", 0),
                "at": time.time(),
                "elapsed_s": round(time.monotonic() - started, 2),
                "active_users": current.environment.runner.user_count,
                "in_flight_orders": _in_flight_orders,
                "active_cohort": _latest_cohort,
                "rss_mb": _rss_mb(),
            },
        })

    record_sample()
    while _sleep_until(time.monotonic() + interval_s):
        if current.recorder.phase != "measured":
            break
        record_sample()
    if not _stop_bg.is_set() and current.recorder.phase in ("measured", "drain"):
        record_sample()


def start_background():
    rotate_every_s, initial_exp = _init_cohort_zero()
    _bg_greenlets.append(gevent.spawn(_renew_loop, rotate_every_s, initial_exp))
    _bg_greenlets.append(gevent.spawn(_sample_loop))


def stop_background():
    _stop_bg.set()
    gevent.joinall(_bg_greenlets, timeout=5)


@on_start
def run():
    duration_s = current.settings["duration_s"]
    stages = constant(current.settings["users"], duration_s, warmup_s=warmup_seconds(duration_s))
    conduct(stages, before=start_background, afterwards=stop_background)
