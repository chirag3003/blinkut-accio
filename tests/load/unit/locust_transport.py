"""The real client against a stub: what a customer sees of a broken connection.

Not found by discovery, but run by `make test-load` in a process of its own:
importing Locust patches the standard library under every other test.
"""

from locust import events  # First: it patches the standard library.
from locust.contrib.fasthttp import FastHttpSession

import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from common.client import Request
from common.rules import judge
from common.transport import exchange


class Stub(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    seen = []

    def do_POST(self):
        self.rfile.read(int(self.headers["Content-Length"]))
        self.seen.append(self.path)
        match self.path:
            case "/lost":
                self.close_connection = True
                return
            case "/slow":
                time.sleep(1)
                self.close_connection = True
                return
            case "/cut":
                self.answer(200, b'{"reservation_id": "r1"}', length=100)
                self.close_connection = True
            case "/queued":
                self.answer(429, b'{"code": "WAITING_ROOM"}', retry_after="3")
            case "/moved":
                self.answer(302, b"", location="/reserve")
            case _:
                self.answer(200, b'{"reservation_id": "r1"}')

    def answer(self, status, body, length=None, retry_after=None, location=None):
        self.send_response(status)
        self.send_header("Content-Length", str(len(body) if length is None else length))
        self.send_header("X-Correlation-ID", self.headers["X-Correlation-ID"])
        for name, value in {"Retry-After": retry_after, "Location": location}.items():
            if value:
                self.send_header(name, value)
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


class Transport(unittest.TestCase):
    def setUp(self):
        Stub.seen = []
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Stub)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.addCleanup(lambda: self.session.client.clientpool.close())
        self.session = FastHttpSession(f"http://127.0.0.1:{self.server.server_port}", events.request, None,
                                       insecure=False, max_retries=0, connection_timeout=0.3, network_timeout=0.3)

    def send(self, path):
        request = Request("POST", "/api/cart/reserve", path, body={"qty": 1})
        return exchange(self.session, request, {"X-Correlation-ID": "c-1"}, lambda a: judge(a, request.check, True))

    def test_an_answer_with_its_headers(self):
        answer, ruling, started, ms = self.send("/reserve")
        self.assertEqual((answer.status, answer.body), (200, {"reservation_id": "r1"}))
        self.assertEqual(answer.headers["x-correlation-id"], "c-1")
        self.assertLess(abs(time.time() - started), 5)
        self.assertGreater(ms, 0)
        self.assertEqual(self.send("/queued")[0].retry_after, 3)

    def test_a_missing_answer_is_recorded_and_never_sent_twice(self):
        self.send("/reserve")  # The next request uses a connection that worked before.
        for path, error in (("/lost", "connection lost"), ("/slow", "timeout"), ("/cut", None)):
            with self.subTest(path=path):
                answer, ruling, _, _ = self.send(path)
                self.assertEqual((answer.status, ruling.action.value), (0, "replay"))
                if error:
                    self.assertEqual(answer.error, error)
                self.assertEqual(Stub.seen.count(path), 1)

    def test_a_redirect_is_not_followed(self):
        answer, ruling, _, _ = self.send("/moved")
        self.assertEqual((answer.status, ruling.action.value), (302, "broken"))
        self.assertEqual(Stub.seen, ["/moved"])
