"""Turns a request for a run into resolved, checked settings.

A scenario is a package in scenarios/, found by its name. It states its own
PROFILES and VARIANTS, so adding one changes no list here.
"""

import importlib
import ipaddress
import json
import pkgutil
import random
import re
import socket
import uuid
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlsplit

import scenarios


class SettingsError(ValueError):
    pass


# Options of every scenario, with their defaults.
LIMITS = {
    "window_s": 120,  # How long one journey may keep trying.
    "request_timeout_s": 10,
    "barrier_timeout_s": 60,  # For all customers to get ready.
    "drain_s": 60,  # For work in flight after the measured window.
    "workers": 1,  # Generator processes, which share the customers.
    "saturation_percent": 90,  # Of generator CPU, memory or link: figures are then its limit.
}
SIZES = ("users", "stock", "duration_s")  # A profile sets those that its scenario has.
RUN_ID = re.compile(r"[a-z0-9][a-z0-9-]{0,39}")


def scenario_names():
    return sorted(m.name.replace("_", "-") for m in pkgutil.iter_modules(scenarios.__path__))


def load_scenario(name):
    if name not in scenario_names():
        raise SettingsError(f"SCENARIO must be one of {', '.join(scenario_names())}")
    return importlib.import_module("scenarios." + name.replace("-", "_"))


def resolve(options):
    """Returns one settings dict for each variant to run."""
    options = {name: value for name, value in options.items() if value not in (None, "")}
    scenario = load_scenario(options.get("scenario"))
    profile = options.get("profile", "small")
    if profile not in scenario.PROFILES:
        raise SettingsError(f"PROFILE must be one of {', '.join(scenario.PROFILES)} for this scenario")
    sizes = scenario.PROFILES[profile]
    overrides = {}
    for name in (*SIZES, *LIMITS, "seed"):
        if name in options:
            overrides[name] = _whole_number(name, options[name])
            if name in SIZES and name not in sizes:
                raise SettingsError(f"{name} does not apply to this scenario")
    run = {
        "scenario": options["scenario"], "profile": profile, "host": _host(options.get("host")),
        "seed": random.randrange(2**31), **sizes, **LIMITS, **overrides, "overrides": overrides,
    }
    run["target"] = _target(run["host"])
    scenario.validate(run)
    if run["workers"] > run["users"]:
        raise SettingsError("WORKERS must not exceed USERS")

    run_id = options.get("run_id") or f"{datetime.now(UTC):%Y%m%d-%H%M%S}-{uuid.uuid4().hex[:4]}"
    if not RUN_ID.fullmatch(run_id):
        raise SettingsError("RUN_ID must be up to 40 lower case letters, digits and dashes")
    variants = scenario.VARIANTS
    if "variant" in options:
        if options["variant"] not in variants:
            raise SettingsError(f"VARIANT must be one of {', '.join(variants) or 'none'} for this scenario")
        variants = (options["variant"],)
    if not variants:
        return [run | {"run_id": run_id, "variant": None}]
    return [run | {"run_id": f"{run_id}-{variant}", "variant": variant} for variant in variants]


# What Flow 10 §10.9 asks of a report that only the operator knows.
FACTS = ("host", "replicas", "limits", "payment_profile", "dataset", "warm_up", "cleanup", "source_ips",
         "generator", "generator_network_mbit", "resource_graphs", "gateway_red", "notes")


def operator_facts(path):
    """The FACTS file: a JSON object with any of the names above."""
    if not path:
        return {}
    try:
        facts = json.loads(Path(path).read_text())
    except (OSError, ValueError) as error:
        raise SettingsError(f"FACTS: cannot read {path}: {type(error).__name__}") from None
    if not isinstance(facts, dict) or set(facts) - set(FACTS):
        raise SettingsError(f"FACTS must be a JSON object with names out of {', '.join(FACTS)}")
    speed = facts.get("generator_network_mbit")
    if speed is not None and (type(speed) not in (int, float) or speed <= 0):
        raise SettingsError("FACTS: generator_network_mbit must be a positive number")
    return facts


def workers(options, runs, key):
    """Where the workers of the runs are: {"local_workers", "address"}."""
    total = runs[0]["workers"]
    given = options.get("local_workers")
    local = total if given in (None, "") else (_whole_number("local_workers", given) if str(given) != "0" else 0)
    if local > total:
        raise SettingsError("LOCAL_WORKERS must not exceed WORKERS")
    host, _, port = (options.get("coordinator") or "127.0.0.1:0").rpartition(":")
    if not host or not port.isdigit():
        raise SettingsError("COORDINATOR must be host:port")
    if local < total:
        if not key or port == "0":
            raise SettingsError("remote workers need LOAD_KEY and a COORDINATOR port")
        if len(runs) > 1:
            raise SettingsError("remote workers join one run at a time: set VARIANT")
    return {"local_workers": local, "address": (host, int(port))}


def _whole_number(name, value):
    try:
        number = int(str(value))
    except ValueError:
        number = -1
    if number < (0 if name == "seed" else 1):
        raise SettingsError(f"{name} must be a positive whole number, not {value!r}")
    return number


def _host(value):
    url = urlsplit(value or "")
    if url.scheme not in ("http", "https") or not url.hostname or url.username is not None or url.password is not None or url.path not in ("", "/") or url.query:
        raise SettingsError("HOST must be an address like https://blinkut.example.com")
    return f"{url.scheme}://{url.netloc}"


def _target(host):
    """local: a stack on this machine or network. Its results are never M6 evidence."""
    try:
        found = socket.getaddrinfo(urlsplit(host).hostname, None)
    except OSError:
        return "deployment"
    return "local" if any(ipaddress.ip_address(f[4][0].split("%")[0]).is_private for f in found) else "deployment"
