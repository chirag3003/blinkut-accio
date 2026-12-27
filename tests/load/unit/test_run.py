"""The whole command with real Locust processes against a stub Gateway."""

import json
import os
import shlex
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from unit import stub_gateway

HERE = Path(__file__).resolve().parent


class WholeRun(unittest.TestCase):
    def load(self, gateway, **options):
        self.addCleanup(gateway.close)
        reports = tempfile.TemporaryDirectory()
        self.addCleanup(reports.cleanup)
        environment = {name: os.environ[name] for name in ("PATH", "HOME") if name in os.environ} | {
            "HOST": gateway.url, "SCENARIO": "hot-sku", "VARIANT": "ordinary", "USERS": "30", "STOCK": "5", "RUN_ID": "t",
            "REPORTS": reports.name, "AUDIT": shlex.join([sys.executable, str(HERE / "stub_gateway.py"), gateway.url]),
        } | options
        done = subprocess.run([sys.executable, str(HERE.parent / "run.py")], env=environment, capture_output=True, text=True, timeout=120)
        self.directory = Path(reports.name) / "t-ordinary"
        self.output = done.stdout + done.stderr
        return done.returncode, json.loads((self.directory / "summary.json").read_text())

    def test_an_honest_gateway_passes(self):
        code, summary = self.load(stub_gateway.Gateway())
        self.assertEqual((code, summary["verdict"]), (0, "passed"), self.output)
        self.assertEqual(summary["sales"]["oversell_units"], 0)
        self.assertEqual(summary["metrics"]["overall"]["attempts"], 30)
        for name in self.directory.iterdir():
            self.assertNotIn("eyJstub", name.read_text(), name)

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
