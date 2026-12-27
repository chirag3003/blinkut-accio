"""Starts the Locust processes of a run and waits for them. Never imports locust."""

import os
import secrets
import subprocess
import sys
import time
from pathlib import Path

from common.cluster import Coordinator

LOAD = Path(__file__).resolve().parents[1]
# All that a generator inherits. It must never see a database or a secret.
GENERATOR_ENVIRONMENT = ("PATH", "HOME", "LANG", "LC_ALL", "TMPDIR", "SSL_CERT_FILE", "SSL_CERT_DIR")


def generator_environment():
    return {name: os.environ[name] for name in GENERATOR_ENVIRONMENT if name in os.environ}


def generate(settings, fixture, directory, *, local_workers, address, key, ui):
    """Runs the customers until every worker has ended. Returns how they ended:
    exit_code is 0, another code, or None if a process hung."""
    remote = settings["workers"] - local_workers
    key = key or secrets.token_hex(16)
    coordinator = Coordinator(directory, settings, fixture, key, address)
    if remote:
        print(f"  waiting for {remote} remote workers on port {coordinator.address[1]}", flush=True)
    host, port = coordinator.address
    target = f"{'127.0.0.1' if host == '0.0.0.0' else host}:{port}"
    longest = sum(settings[name] for name in ("window_s", "drain_s", "request_timeout_s")) + \
        2 * settings["barrier_timeout_s"] + settings.get("duration_s", 0) + 120
    deadline = time.monotonic() + longest
    workers = [_start(directory, "locust" if n == 0 else f"locust-{n}", target, key, ui and n == 0)
               for n in range(local_workers)]
    codes = [_wait(worker, deadline) for worker in workers]
    coordinator.close(wait_s=max(deadline - time.monotonic(), 0) if remote else 0)
    worst = None if None in codes else next((code for code in codes if code), 0)
    return {"exit_code": worst, "local_exit_codes": codes}


def join(address, key, reports, wait_s):
    """Runs one worker for a coordinator elsewhere. Returns its exit code."""
    directory = Path(reports) / f"worker-{os.getpid()}-{int(time.time())}"
    directory.mkdir(parents=True)
    worker = _start(directory, "locust", address, key, False, wait_s)
    code = worker.wait()
    print(f"worker ended with exit code {code}; its log is {directory / 'locust.log'}")
    return code


def _start(directory, name, address, key, ui, wait_s=30):
    environment = generator_environment() | {"LOAD_COORDINATOR": address, "LOAD_KEY": key, "LOAD_JOIN_WAIT_S": str(wait_s)}
    # The worker replaces --users and --spawn-rate with its share.
    argv = [sys.executable, "-m", "locust", "-f", str(LOAD / "locustfile.py"),
            *(("--autostart", "--web-host", "127.0.0.1") if ui else ("--headless",)),
            "--users", "1", "--spawn-rate", "1", "--csv", str(directory / name), "--csv-full-history",
            "--html", str(directory / f"{name}.html")]
    with open(directory / f"{name}.log", "w") as log:
        return subprocess.Popen(argv, cwd=LOAD, env=environment, stdin=subprocess.DEVNULL, stdout=log, stderr=log)


def _wait(process, deadline):
    try:
        return process.wait(max(deadline - time.monotonic(), 0))
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()
        return None
