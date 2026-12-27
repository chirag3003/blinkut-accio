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

from common import audit, fixtures, launch, report, settings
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
    "facts": "JSON file of what only the operator knows about the system, for the report",
    "local_workers": "worker processes to start here (default all of WORKERS)",
    "coordinator": "host:port that workers connect to (default a free loopback port)",
    "join": "run one worker for the coordinator at host:port, and nothing else",
    "join_wait_s": "how long a joining worker tries to connect (default 600)",
    "ui": "1 to watch the first worker in Locust's web UI, on http://127.0.0.1:8089",
    **{name: f"default {value}" for name, value in settings.LIMITS.items()},
}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    for name, text in OPTIONS.items():
        parser.add_argument("--" + name.replace("_", "-"), default=os.environ.get(name.upper()), help=text)
    options = vars(parser.parse_args())
    reports = Path(options["reports"] or HERE / "reports")
    key = os.environ.get("LOAD_KEY")
    try:
        if options["join"]:
            if not key:
                raise ValueError("set LOAD_KEY to the key of the coordinator")
            return launch.join(options["join"], key, reports, float(options["join_wait_s"] or 600))
        runs = settings.resolve(options)
        audit_command = audit.command(options["audit"])
        workers = settings.workers(options, runs, key)
        facts = settings.operator_facts(options["facts"])
    except ValueError as problem:
        parser.error(str(problem))
    workers |= {"key": key, "ui": options["ui"] == "1"}
    verdicts = []
    for run in runs:
        run |= {"flash_product": options["flash_product"] or "product-01", "revision": options["revision"] or None, "operator": facts}
        verdicts.append(execute(run, reports / run["run_id"], audit_command, workers))
    return EXIT_CODES[max(verdicts)]


def execute(run, directory, audit_command, workers):
    print(f"{run['run_id']}: {run['scenario']} at {run['profile']} against {run['host']}", flush=True)
    try:
        directory.mkdir(parents=True)
    except FileExistsError:
        print(f"  {directory} exists: choose another RUN_ID", file=sys.stderr)
        return Verdict.INCONCLUSIVE
    run |= {"started_at": now(), "command": make_command(run), "generator": describe_generator()}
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
    ended = launch.generate(run, fixture, directory, **workers)
    save(directory / "generator.json", ended | {"finished_at": now()})
    take_audit(audit_command, fixture, directory, "closing")
    return finish(directory)


def now():
    return f"{datetime.now(UTC):%Y-%m-%dT%H:%M:%SZ}"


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
