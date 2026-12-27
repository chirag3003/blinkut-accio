"""Writes the sanitized version of a report for publication (Flow 10 §10.9).

    .venv/bin/python publish.py reports/<run-id>

Only what comes from the summary is published: the summary, the report and the
graphs of the generator. Records, audits, fixtures and logs stay behind. Secrets
and setup responses are removed from every value, and nothing is written if
something that looks like one remains.
"""

import argparse
import json
import re
import sys
from pathlib import Path

from common import graphs, render
from common.settings import RUN_ID

RESULTS = Path(__file__).resolve().parents[2] / "docs" / "results"
REMOVED = "[removed]"
SECRET_NAMES = r"(?:token|secret|password|passwd|authorization|cookie|api[_-]?key|ingestion[_-]?key|database_url)"
SECRETS = (
    (re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----.*", re.S), REMOVED),
    (re.compile(r"""\\?["']users\\?["']\s*:\s*\[\s*\{.*""", re.S), REMOVED),  # An evaluation setup response.
    (re.compile(r"eyJ[A-Za-z0-9_-]{4,}(?:\.[A-Za-z0-9_-]+)*"), REMOVED),
    (re.compile(r"(?i)\b(bearer\s+)(?!\[removed\])[^\s\"',}]+"), rf"\1{REMOVED}"),
    (re.compile(r"(?<=://)[^/\s\"'<>]*@"), ""),  # Credentials in an address.
    (re.compile(r"\+\d{8,15}\b"), REMOVED),  # A phone number.
    (re.compile(r"\b(v1|sha256)=[0-9a-f]{16,}"), rf"\1={REMOVED}"),
    (re.compile(rf"(?i)({SECRET_NAMES}[\w-]*\\?[\"']?\s*[:=]\s*\\?[\"']?)(?!\[removed\]|bearer )[^\s\"',;&}}\\]+"), rf"\1{REMOVED}"),
)


def scrub(value, name=""):
    """The value without secrets. name is the key that holds it."""
    if value is not None and re.search(SECRET_NAMES, name, re.I):
        return REMOVED
    if isinstance(value, dict):
        return {scrub(key): scrub(found, str(key)) for key, found in value.items()}
    if isinstance(value, list):
        if name == "users" and any(isinstance(item, dict) for item in value):
            return REMOVED
        return [scrub(item) for item in value]
    if isinstance(value, str):
        for pattern, replacement in SECRETS:
            value = pattern.sub(replacement, value)
    return value


def publish(run, results):
    summary = scrub(json.loads((run / "summary.json").read_text()))
    run_id = summary["run_id"]
    if not RUN_ID.fullmatch(run_id.removeprefix("combined-")[:40]) or Path(run_id).name != run_id:
        raise ValueError(f"not a run ID: {run_id!r}")
    files = {"summary.json": json.dumps(summary, indent=2) + "\n",
             "report.md": render.combined(summary) if "runs" in summary else render.run(summary)}
    chart = graphs.resources((summary.get("resources") or {}).get("samples"))
    if chart:
        files["resources.svg"] = chart
    for name, text in files.items():
        for pattern, _ in SECRETS:
            if found := pattern.search(text):
                raise ValueError(f"{name} would still hold something secret near character {found.start()}")
    out = results / run_id
    out.mkdir(parents=True)
    for name, text in files.items():
        (out / name).write_text(text)
    return out


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("run", type=Path, help="a report directory, of one run or combined")
    parser.add_argument("--out", type=Path, default=RESULTS, help="default docs/results")
    options = parser.parse_args()
    try:
        print(publish(options.run, options.out))
    except (OSError, ValueError, KeyError) as problem:
        print(f"not published: {problem}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
