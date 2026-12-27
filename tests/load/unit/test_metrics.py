import unittest

from common import metrics


def attempt(ms=10.0, at=0.0, status=200, code=None, why="first", ruling="accept", route="GET /a", error=None):
    return {"at": at, "ms": ms, "status": status, "code": code, "why": why, "ruling": ruling, "route": route,
            "error": error, "expected": ruling in ("accept", "shortage", "wait")}


class Percentiles(unittest.TestCase):
    def test_nearest_rank(self):
        values = [15, 20, 35, 40, 50]
        for p, want in ((5, 15), (30, 20), (40, 20), (50, 35), (95, 50), (100, 50)):
            self.assertEqual(metrics.percentile(values, p), want)
        self.assertIsNone(metrics.percentile([], 95))

    def test_they_come_from_every_observation(self):
        # 99 fast answers of one worker and one slow one of another: averaging
        # the workers' own p95 would report about 500 ms.
        merged = [attempt(ms=1.0) for _ in range(99)] + [attempt(ms=1000.0)]
        latency = metrics.summarize(merged, 0, 1)["latency_ms"]["all"]
        self.assertEqual((latency["p50"], latency["p95"], latency["p99"]), (1.0, 1.0, 1.0))


class Summary(unittest.TestCase):
    def test_rates_and_counts(self):
        got = metrics.summarize([
            attempt(ms=10), attempt(ms=30, why="retry"),
            attempt(ms=100, status=409, code="INSUFFICIENT_STOCK", ruling="shortage"),
            attempt(ms=100, status=429, code="WAITING_ROOM", ruling="wait"),
            attempt(ms=100, status=503, code="SERVICE_UNAVAILABLE", ruling="replay"),
            attempt(ms=9000, status=0, ruling="replay", error="timeout", why="replay"),
            attempt(ms=100, status=404, ruling="broken"), attempt(ms=100, status=404, ruling="broken"),
        ], 0, 4)
        self.assertEqual((got["attempts"], got["completed"]), (8, 7))
        self.assertEqual(got["rps_sustained"], 1.75)  # 7 answers in 4 s.
        self.assertEqual(got["technical_error_rate"], 0.25)  # (503 + timeout) / 8.
        self.assertAlmostEqual(got["http_5xx_rate"], 1 / 7)
        self.assertAlmostEqual(got["non_2xx_share"], 5 / 7)
        self.assertEqual(got["locust_failure_rate"], 0.5)
        self.assertEqual(got["contract_failures"], 2)
        self.assertEqual(got["status"], {"200": 2, "404": 2, "409 INSUFFICIENT_STOCK": 1, "429 WAITING_ROOM": 1,
                                         "503 SERVICE_UNAVAILABLE": 1, "no response: timeout": 1})
        self.assertEqual(got["why"], {"first": 6, "retry": 1, "replay": 1})
        self.assertEqual(got["latency_ms"]["success"]["p99"], 30)
        self.assertEqual(got["latency_ms"]["all"]["p99"], 100)  # A lost response has no latency.

    def test_a_malformed_success_is_not_a_successful_latency(self):
        got = metrics.summarize([attempt(ms=10), attempt(ms=900, ruling="broken"), attempt(ms=900, status=201, ruling="broken")], 0, 1)
        self.assertEqual((got["latency_ms"]["success"]["count"], got["latency_ms"]["success"]["p99"]), (1, 10))
        self.assertEqual(got["latency_ms"]["all"]["count"], 3)

    def test_peak_is_the_busiest_second(self):
        attempts = [attempt(at=100.1, ms=1)] * 6 + [attempt(at=101.5, ms=1)] * 2
        got = metrics.summarize(attempts, 100.0, 2)
        self.assertEqual((got["rps_peak"], got["rps_sustained"]), (6, 4))

    def test_a_window_below_a_second_has_one_rate(self):
        got = metrics.summarize([attempt(at=100.1, ms=1)] * 10, 100.0, 0.5)
        self.assertEqual((got["rps_peak"], got["rps_sustained"]), (20, 20))

    def test_nothing_measured_is_not_zero_latency(self):
        got = metrics.summarize([], 0, 10)
        self.assertIsNone(got["technical_error_rate"])
        self.assertIsNone(got["latency_ms"]["all"]["p95"])
