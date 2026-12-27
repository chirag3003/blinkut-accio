"""The numbers of Flow 10 §10.5, from the merged records of single attempts."""

import math
from collections import Counter


def percentile(ordered, p):
    """The nearest-rank percentile of sorted values, or None without any."""
    if not ordered:
        return None
    return ordered[max(math.ceil(p / 100 * len(ordered)), 1) - 1]


def spread(values):
    ordered = sorted(values)
    return {f"p{p}": percentile(ordered, p) for p in (50, 95, 99)} | {"count": len(ordered)}


def summarize(attempts, opened_at, seconds):
    """opened_at and seconds describe the interval the attempts were measured in."""
    answered = [a for a in attempts if a["status"]]
    server_errors = sum(a["status"] >= 500 for a in answered)
    lost = len(attempts) - len(answered)
    return {
        "attempts": len(attempts),
        "completed": len(answered),
        "rps_sustained": _share(len(answered), seconds),
        "rps_peak": _peak(answered, opened_at, seconds),
        "latency_ms": {
            "all": spread(a["ms"] for a in answered),
            "success": spread(a["ms"] for a in answered if a["ruling"] == "accept"),
        },
        "technical_error_rate": _share(server_errors + lost, len(attempts)),
        "http_5xx_rate": _share(server_errors, len(answered)),
        "non_2xx_share": _share(sum(a["status"] >= 300 for a in answered), len(answered)),
        "locust_failure_rate": _share(sum(not a["expected"] for a in attempts), len(attempts)),
        "contract_failures": sum(a["ruling"] == "broken" for a in attempts),
        "status": dict(sorted(Counter(map(_category, attempts)).items())),
        "why": dict(Counter(a["why"] for a in attempts)),
    }


def by(field, attempts, opened_at, seconds):
    groups = {}
    for attempt in attempts:
        groups.setdefault(attempt[field], []).append(attempt)
    return {name: summarize(group, opened_at, seconds) for name, group in sorted(groups.items())}


def _share(part, whole):
    return part / whole if whole else None


def _peak(answered, opened_at, seconds):
    if seconds < 1:
        return _share(len(answered), seconds)
    busy = Counter(int(a["at"] + a["ms"] / 1000 - opened_at) for a in answered)
    return max(busy.values(), default=0)


def _category(attempt):
    if not attempt["status"]:
        return f"no response: {attempt['error']}"
    return f"{attempt['status']} {attempt['code'] or ''}".rstrip()
