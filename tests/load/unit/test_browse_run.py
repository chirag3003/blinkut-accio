"""Whole-command test of a staged scenario (catalog) across two local Locust workers against a stub."""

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


class StagedWholeRun(unittest.TestCase):
    def test_catalog_runs_cleanly_with_two_workers(self):
        gateway = stub_gateway.Gateway()
        self.addCleanup(gateway.close)
        reports = tempfile.TemporaryDirectory()
        self.addCleanup(reports.cleanup)
        environment = {name: os.environ[name] for name in ("PATH", "HOME") if name in os.environ} | {
            "HOST": gateway.url,
            "SCENARIO": "catalog",
            "USERS": "6",
            "DURATION_S": "4",
            "WORKERS": "2",
            "RUN_ID": "catw",
            "REPORTS": reports.name,
            "AUDIT": shlex.join([sys.executable, str(HERE / "stub_gateway.py"), gateway.url]),
        }
        done = subprocess.run([sys.executable, str(HERE.parent / "run.py")], env=environment,
                              capture_output=True, text=True, timeout=120)
        output = done.stdout + done.stderr
        run_dir = Path(reports.name) / "catw"
        summary = json.loads((run_dir / "summary.json").read_text())
        self.assertEqual((done.returncode, summary["verdict"]), (0, "passed"), output)
        self.assertEqual(len(list(run_dir.glob("shard-*.jsonl"))), 2)
        md = (run_dir / "report.md").read_text()
        self.assertIn("## Cache windows", md)
        self.assertIn("## Stages as run", md)


if __name__ == "__main__":
    unittest.main()
