"""Runs the operator's audit command. Only this process may hold its credentials."""

import json
import os
import shlex
import subprocess
from pathlib import Path

REPOSITORY = Path(__file__).resolve().parents[3]
TIMEOUT_S = 120


def command(given):
    """The AUDIT setting, or this repository's own command if it has a database."""
    if given:
        return shlex.split(given)
    has_database = os.environ.get("DATABASE_URL") or os.environ.get("DATABASE_URL_FILE")
    return ["go", "run", "./cmd/audit"] if has_database else None


def take(argv, pairs, output):
    """Saves a snapshot of the pairs. Returns why there is none, or None."""
    if argv is None:
        return "no audit command: set AUDIT or DATABASE_URL"
    argv = [*argv, *(word for p in pairs for word in ("-pair", f"{p['store_id']}/{p['product_id']}"))]
    try:
        done = subprocess.run(argv, cwd=REPOSITORY, capture_output=True, text=True, timeout=TIMEOUT_S, stdin=subprocess.DEVNULL)
    except (OSError, subprocess.TimeoutExpired) as error:
        return f"the audit command did not run: {type(error).__name__}"
    if done.returncode:
        return f"the audit command failed: {done.stderr.strip()[-300:]}"
    try:
        json.loads(done.stdout)
    except ValueError:
        return "the audit command did not print JSON"
    output.write_text(done.stdout)
    return None
