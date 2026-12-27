"""The whole command with real Locust processes against a stub Gateway."""

import json
import os
import shlex
import socket
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import psutil

from unit import stub_gateway

HERE = Path(__file__).resolve().parent


class WholeRun(unittest.TestCase):
    def load(self, gateway, report="t-ordinary", **options):
        self.addCleanup(gateway.close)
        reports = tempfile.TemporaryDirectory()
        self.addCleanup(reports.cleanup)
        environment = {name: os.environ[name] for name in ("PATH", "HOME") if name in os.environ} | {
            "HOST": gateway.url, "SCENARIO": "hot-sku", "VARIANT": "ordinary", "USERS": "30", "STOCK": "5", "RUN_ID": "t",
            "REPORTS": reports.name, "AUDIT": shlex.join([sys.executable, str(HERE / "stub_gateway.py"), gateway.url]),
        } | options
        done = subprocess.run([sys.executable, str(HERE.parent / "run.py")], env=environment, capture_output=True, text=True, timeout=120)
        self.directory = Path(reports.name) / report
        self.output = done.stdout + done.stderr
        return done.returncode, json.loads((self.directory / "summary.json").read_text())

    def test_an_honest_gateway_passes(self):
        code, summary = self.load(stub_gateway.Gateway())
        self.assertEqual((code, summary["verdict"]), (0, "passed"), self.output)
        self.assertEqual(summary["sales"]["oversell_units"], 0)
        self.assertEqual(summary["metrics"]["overall"]["attempts"], 30)
        for name in self.directory.iterdir():
            self.assertNotIn("eyJstub", name.read_text(), name)

    def test_several_workers_share_the_customers_and_start_together(self):
        code, summary = self.load(stub_gateway.Gateway(), WORKERS="3", USERS="31")
        self.assertEqual((code, summary["verdict"]), (0, "passed"), self.output)
        workers = summary["workers"]
        self.assertEqual(sorted(w["customers"] for w in workers), [10, 10, 11])
        self.assertEqual(len(list(self.directory.glob("shard-*.jsonl"))), 3)
        asked = [{a["customer"] for a in map(json.loads, shard.read_text().splitlines())
                  if a["kind"] == "attempt" and a["role"] == "contest"} for shard in self.directory.glob("shard-*.jsonl")]
        self.assertEqual(len(set().union(*asked)), 31)
        self.assertEqual(sum(map(len, asked)), 31)  # No customer in two workers.
        self.assertEqual(summary["metrics"]["overall"]["attempts"], 31)

    def test_staged_workers_deliver_all_their_records(self):
        code, summary = self.load(stub_gateway.Gateway(), SCENARIO="checkout", VARIANT="", STOCK="1000", USERS="6",
                                  DURATION_S="5", WORKERS="2", report="t")
        self.assertEqual((code, summary["verdict"]), (0, "passed"), self.output)
        self.assertEqual(sorted(w["customers"] for w in summary["workers"]), [3, 3])
        stage, = summary["stages_run"]
        self.assertEqual(stage["target"], 6)
        self.assertGreater(summary["figures"]["Orders"]["confirmed"], 0)

    def test_a_killed_worker_leaves_the_run_inconclusive(self):
        def kill_one():
            workers = [p for p in psutil.Process().children(recursive=True) if "locustfile.py" in " ".join(p.cmdline())]
            workers[-1].kill()

        code, summary = self.load(stub_gateway.Gateway(on_first_reserve=kill_one), WORKERS="3")
        self.assertEqual((code, summary["verdict"]), (3, "inconclusive"), self.output)
        broken = [c["check"] for c in summary["checks"] if c["result"] != "passed"]
        self.assertIn("generator records complete", broken)

    def test_a_missing_worker_means_nobody_starts(self):
        with socket.create_server(("127.0.0.1", 0)) as held:
            port = held.getsockname()[1]
        code, summary = self.load(stub_gateway.Gateway(), WORKERS="2", LOCAL_WORKERS="1", LOAD_KEY="k",
                                  COORDINATOR=f"127.0.0.1:{port}", BARRIER_TIMEOUT_S="3")
        self.assertEqual((code, summary["verdict"]), (3, "inconclusive"), self.output)
        broken = [c["check"] for c in summary["checks"] if c["result"] != "passed"]
        self.assertIn("all customers started together", broken)
        self.assertEqual(summary["journeys"]["contest"], {})

    def test_a_worker_started_elsewhere_joins(self):
        with socket.create_server(("127.0.0.1", 0)) as held:
            address = f"127.0.0.1:{held.getsockname()[1]}"
        with tempfile.TemporaryDirectory() as reports:
            joiner = subprocess.Popen([sys.executable, str(HERE.parent / "run.py"), "--join", address, "--reports", reports],
                                      env={"PATH": os.environ["PATH"], "LOAD_KEY": "k"}, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            self.addCleanup(joiner.kill)
            code, summary = self.load(stub_gateway.Gateway(), WORKERS="2", LOCAL_WORKERS="1", LOAD_KEY="k", COORDINATOR=address)
            self.assertEqual((code, summary["verdict"]), (0, "passed"), self.output)
            self.assertEqual(joiner.wait(30), 0, joiner.stdout.read())
            joiner.stdout.close()

    def test_one_oversold_unit_fails(self):
        code, summary = self.load(stub_gateway.Gateway(oversell=1))
        self.assertEqual((code, summary["verdict"], summary["sales"]["oversell_units"]), (1, "failed", 1), self.output)

    def test_lost_responses_are_reconciled(self):
        code, summary = self.load(stub_gateway.Gateway(lose=10))
        self.assertEqual((code, summary["verdict"]), (0, "passed"), self.output)
        overall = summary["metrics"]["overall"]
        self.assertEqual(overall["why"], {"first": 30, "replay": 10})
        self.assertEqual(overall["technical_error_rate"], 0.25)

    def test_responses_that_never_arrive_are_inconclusive(self):
        code, summary = self.load(stub_gateway.Gateway(always_lose=2))
        self.assertEqual((code, summary["verdict"]), (3, "inconclusive"), self.output)
        self.assertEqual(summary["journeys"]["contest"]["unknown"], 2)
