"""Runs one load scenario and says whether it passed.

    .venv/bin/python run.py --scenario hot-sku --host https://...

Prepares fresh fixtures through the public API, takes the opening audit, lets
Locust run the customers, takes the closing audit and judges the evidence. Every
option can also be given as an environment variable, which is how make passes it.

Exit codes: 0 passed, 1 failed, 2 invalid settings, 3 inconclusive.
"""

import argparse
import json
import os
import platform
import shlex
import subprocess
import sys
from datetime import UTC, datetime
from importlib.metadata import version
from pathlib import Path

from common import audit, fixtures, report, settings
from common.verdict import EXIT_CODES, Verdict

HERE = Path(__file__).resolve().parent
OPTIONS = {
    "scenario": "one of " + ", ".join(settings.scenario_names()),
    "profile": "small (default), standard or stress",
    "host": "address of the Gateway",
    "variant": "only this variant of the scenario",
    "users": "customers, instead of the profile's",
    "stock": "opening units, instead of the profile's",
    "duration_s": "measured seconds, instead of the profile's",
    "seed": "random seed",
    "run_id": "name of the run, which must be new",
    "flash_product": "active flash product for flash variants (default product-01)",
    "revision": "deployed commit, for the report",
    "audit": "command that prints the audit; -pair arguments are added to it",
    "reports": "directory for raw reports",
    **{name: f"default {value}" for name, value in settings.LIMITS.items()},
}
# All that the generator inherits. It must never see a database or a secret.
GENERATOR_ENVIRONMENT = ("PATH", "HOME", "LANG", "LC_ALL", "TMPDIR", "SSL_CERT_FILE", "SSL_CERT_DIR")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    for name, text in OPTIONS.items():
        parser.add_argument("--" + name.replace("_", "-"), default=os.environ.get(name.upper()), help=text)
    options = vars(parser.parse_args())
    try:
        runs = settings.resolve(options)
        audit_command = audit.command(options["audit"])
    except ValueError as problem:
        parser.error(str(problem))
    reports = Path(options["reports"] or HERE / "reports")
    verdicts = []
    for run in runs:
        run |= {"flash_product": options["flash_product"] or "product-01", "revision": options["revision"] or None}
        verdicts.append(execute(run, reports / run["run_id"], audit_command))
    return EXIT_CODES[max(verdicts)]


def execute(run, directory, audit_command):
    print(f"{run['run_id']}: {run['scenario']} at {run['profile']} against {run['host']}", flush=True)
    try:
        directory.mkdir(parents=True)
    except FileExistsError:
        print(f"  {directory} exists: choose another RUN_ID", file=sys.stderr)
        return Verdict.INCONCLUSIVE
    run |= {"started_at": f"{datetime.now(UTC):%Y-%m-%dT%H:%M:%SZ}", "command": make_command(run), "generator": describe_generator()}
    save(directory / "settings.json", run)
    try:
        api = fixtures.Api(run["host"])
        fixtures.check_health(api)
        fixture = settings.load_scenario(run["scenario"]).prepare(run, api)
    except fixtures.SetupError as problem:
        print(f"  not started: {problem}", file=sys.stderr)
        return finish(directory)
    save(directory / "fixture.json", fixtures.without_tokens(fixture))
    take_audit(audit_command, fixture, directory, "opening")
    save(directory / "generator.json", {"exit_code": generate(run, fixture, directory)})
    take_audit(audit_command, fixture, directory, "closing")
    return finish(directory)


def make_command(run):
    """Repeats this run with a new ID. AUDIT is left out: it may name the operator's host."""
    given = {"HOST": run["host"], "SCENARIO": run["scenario"], "PROFILE": run["profile"], "VARIANT": run["variant"],
             "SEED": run["seed"], **{name.upper(): value for name, value in run["overrides"].items()}}
    return shlex.join(["make", "load", *(f"{name}={value}" for name, value in given.items() if value is not None)])


def describe_generator():
    commit = subprocess.run(["git", "describe", "--always", "--dirty", "--abbrev=40", "--exclude=*"], cwd=HERE, capture_output=True, text=True)
    return {"locust": version("locust"), "python": platform.python_version(), "system": platform.platform(),
            "cpus": os.cpu_count(), "commit": commit.stdout.strip() or None}


def take_audit(command, fixture, directory, when):
    problem = audit.take(command, fixture["pairs"], directory / f"audit-{when}.json")
    if problem:
        print(f"  {when} audit missing: {problem}", file=sys.stderr)


def generator_environment():
    return {name: os.environ[name] for name in GENERATOR_ENVIRONMENT if name in os.environ}


def generate(run, fixture, directory):
    """Runs Locust until its conductor ends it. Returns its exit code, or None if it hung."""
    reader, writer = os.pipe()
    environment = generator_environment() | {"LOAD_DIRECTORY": str(directory), "LOAD_CREDENTIALS_FD": str(reader)}
    users = str(run["users"])
    argv = [sys.executable, "-m", "locust", "-f", str(HERE / "locustfile.py"), "--headless", "--host", run["host"],
            "--users", users, "--spawn-rate", users, "--csv", str(directory / "locust"), "--csv-full-history",
            "--html", str(directory / "locust.html")]
    longest = sum(run[name] for name in ("barrier_timeout_s", "window_s", "drain_s", "request_timeout_s")) + run.get("duration_s", 0) + 120
    with open(directory / "locust.log", "w") as log:
        process = subprocess.Popen(argv, cwd=HERE, env=environment, pass_fds=[reader], stdin=subprocess.DEVNULL, stdout=log, stderr=log)
    os.close(reader)
    try:
        with os.fdopen(writer, "w") as pipe:
            json.dump(fixture, pipe)
    except BrokenPipeError:
        pass  # It ended before reading. Its exit code says so.
    try:
        return process.wait(longest)
    except subprocess.TimeoutExpired:
        return None
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()


def finish(directory):
    verdict, summary = report.evaluate(directory)
    report.write(directory, summary)
    for check in summary["checks"]:
        if check["result"] != "passed":
            print(f"  {check['result']}: {check['check']}: {check['detail']}")
    sales = summary["sales"]
    if sales:
        print(f"  oversell units: {sales['oversell_units'] if sales['oversell_units'] is not None else 'missing'} "
              f"(client {sales['client_excess']}, database {sales['database_excess'] if sales['database_excess'] is not None else 'missing'}), "
              f"{sales['acknowledged_units']} of {sales['opening_units']} units promised")
    print(f"  {verdict}. {summary['label']}\n  {directory / 'report.md'}", flush=True)
    return verdict


def save(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


if __name__ == "__main__":
    sys.exit(main())
