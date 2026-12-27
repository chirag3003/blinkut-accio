"""Sends one attempt with Locust's client. Imports Locust, which patches the standard library."""

import json

import gevent
from locust.contrib.fasthttp import LocustBadStatusCode

from common.rules import Answer


def exchange(session, request, headers, judge):
    """Locust's own failure flag follows the ruling, never the status alone."""
    with session.request(request.method, request.path or request.route, name=request.route, json=request.body,
                         headers=headers, catch_response=True, allow_redirects=False) as response:
        answer = _answer(response)
        ruling = judge(answer)
        if ruling.expected:
            response.success()
        else:
            response.failure(ruling.reason)
        meta = response.request_meta
    return answer, ruling, meta["start_time"], meta["response_time"]


def _answer(response):
    error = response.request_meta["exception"]
    if response.status_code == 0 or (error is not None and not isinstance(error, LocustBadStatusCode)):
        timed_out = isinstance(error, (TimeoutError, gevent.Timeout)) or "timed out" in str(error)
        return Answer(0, error="timeout" if timed_out else "connection lost")
    try:
        body = json.loads(response.content)
    except (TypeError, ValueError):
        body = None
    return Answer(response.status_code, {k.lower(): v for k, v in response.headers.items()}, body)
