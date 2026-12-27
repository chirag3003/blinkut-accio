"""A saturated generator is named as a limit of the measurement."""

import threading
import time
import unittest

from common import limits, resources


def sample(worker=0, **used):
    return {"worker": worker, "phase": "measured", "interval_s": 1.0, "cpu_percent": 10.0, "host_cpu_percent": 10.0,
            "host_memory_percent": 10.0, "sent_bytes_s": 0.0, "received_bytes_s": 0.0, "lag_ms": 0.0} | used


class Saturation(unittest.TestCase):
    def test_an_idle_generator_limits_nothing(self):
        self.assertEqual(resources.saturation([sample(), sample(worker=1)], 2, 90), [])

    def test_each_limit(self):
        for used, network in (({"cpu_percent": 95.0}, None), ({"host_cpu_percent": 90.0}, None),
                              ({"host_memory_percent": 99.0}, None), ({"lag_ms": 800.0}, None),
                              ({"received_bytes_s": 12e6}, 100)):
            with self.subTest(used=used):
                found = resources.saturation([sample(**used)], 1, 90, network)
                self.assertEqual(len(found), 1, found)

    def test_what_was_not_sampled_is_unknown_not_idle(self):
        for samples in ([sample()], [sample(), sample(worker=1, phase="setup")], [sample(), sample(worker=1, interval_s=0.01)]):
            self.assertIn("unknown", resources.saturation(samples, 2, 90)[0])


class Peaks(unittest.TestCase):
    def test_memory_is_reported_even_after_an_interval_too_short_for_a_rate(self):
        found = resources.peaks([sample(interval_s=0.001, rss_mb=50.0, users=3, cpu_percent=400.0)])
        self.assertEqual((found["rss_mb"], found["users"], found["cpu_percent"]), (50.0, 3, None))


class Sampling(unittest.TestCase):
    def test_a_sample_taken_elsewhere_than_the_sampler_was_made(self):
        sampler, found = resources.Sampler(), []

        def work():
            end = time.monotonic() + 0.5
            while time.monotonic() < end:
                pass
            found.append(sampler.sample())

        thread = threading.Thread(target=work)
        thread.start()
        thread.join()
        self.assertGreater(found[0]["host_cpu_percent"], 0)
        self.assertGreater(found[0]["cpu_percent"], 0)


class Targets(unittest.TestCase):
    def test_a_miss_and_a_figure_that_is_missing(self):
        route = {"latency_ms": {"success": {"p95": 600.0}}}
        rows = limits.targets("run", {"technical_error_rate": None, "routes": {"POST /api/cart/reserve": route}})
        self.assertEqual([r["result"] for r in rows], ["not measured", "missed"])
