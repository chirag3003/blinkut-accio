"""Repeated runs combine, and a published report holds no secret."""

import json
import tempfile
import unittest
from pathlib import Path

import combine
import publish
from common import report
from unit.planted import Planted

TOKEN = "eyJhbGciOiJFZERTQSJ9.eyJzdWIiOiJjMSJ9.c2lnbmF0dXJl"
SETUP_RESPONSE = '{"users": [{"id": "c1", "token": "plain-opaque-token"}]}'
SECRETS = (TOKEN, "plain-opaque-token", "hunter2", "whsec-123", "opaque-bearer", "+919876543210", "0123456789abcdef0123")


def write_run(directory, run_id, *, opened_for=1.0, **operator):
    run = Planted()
    run.settings |= {"run_id": run_id, "operator": operator}
    run.records[1]["seconds"] = opened_for
    for pair in run.fixture["pairs"]:
        pair["store_id"] = f"s-{run_id}"
    for when in (run.opening, run.closing):
        for pair in when["inventory"]["pairs"]:
            pair["store_id"] = f"s-{run_id}"
    directory.mkdir()
    run.write(directory)
    report.write(directory, report.evaluate(directory)[1])
    return directory


class Sanitizing(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def test_no_token_secret_or_setup_response_remains(self):
        run = write_run(self.root / "a", "a", notes=f"Authorization: Bearer opaque-bearer {SETUP_RESPONSE}", host={
            "password": "hunter2", "dsn": "postgres://admin:hunter2@db/blinkut", "users": [{"token": "plain-opaque-token"}]})
        summary = json.loads((run / "summary.json").read_text())
        summary["checks"][0]["detail"] = f"fault: {TOKEN} PAYMENT_WEBHOOK_SECRET=whsec-123 +919876543210 v1=0123456789abcdef0123"
        summary["facts"] = [{"kind": "fact", "name": "setup", "value": SETUP_RESPONSE}]
        (run / "summary.json").write_text(json.dumps(summary))
        out = publish.publish(run, self.root / "results")
        self.assertEqual(sorted(p.name for p in out.iterdir()), ["report.md", "summary.json"])
        for path in out.iterdir():
            text = path.read_text()
            for secret in SECRETS:
                self.assertNotIn(secret, text, path.name)
        published = json.loads((out / "summary.json").read_text())
        self.assertEqual(published["settings"]["users"], 4)  # A count is not a setup response.
        self.assertEqual(published["sales"]["oversell_units"], 0)

    def test_a_published_run_is_not_overwritten(self):
        run = write_run(self.root / "a", "a")
        publish.publish(run, self.root / "results")
        with self.assertRaises(OSError):
            publish.publish(run, self.root / "results")


class Combining(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def summaries(self, *windows):
        return [json.loads((write_run(self.root / f"r{n}", f"r{n}", opened_for=seconds) / "summary.json").read_text())
                for n, seconds in enumerate(windows)]

    def test_each_run_and_the_median(self):
        combined = combine.combine(self.summaries(1.0, 4.0, 2.0))
        self.assertEqual([r["figures"]["reservations/s"] for r in combined["runs"]], [2.0, 0.5, 1.0])
        self.assertEqual(combined["median"]["reservations/s"], {"value": 1.0, "runs": 3})
        self.assertEqual(combined["verdict"], "passed")
        (self.root / "c").mkdir()
        (self.root / "c" / "summary.json").write_text(json.dumps(combined))
        self.assertIn("Median", (publish.publish(self.root / "c", self.root / "results") / "report.md").read_text())

    def test_a_failed_run_is_kept_and_decides(self):
        summaries = self.summaries(1.0, 1.0)
        summaries[1]["verdict"] = "failed"
        combined = combine.combine(summaries)
        self.assertEqual((combined["verdict"], len(combined["runs"])), ("failed", 2))

    def test_runs_that_do_not_belong_together_are_refused(self):
        first, second = self.summaries(1.0, 1.0)
        for runs in ([first], [first, first], [first, second | {"settings": second["settings"] | {"users": 5}}]):
            with self.subTest(runs=len(runs)), self.assertRaises(ValueError):
                combine.combine(runs)
