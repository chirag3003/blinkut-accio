"""Shows repeated runs of one benchmark side by side, with the median of each figure
(Flow 10 §10.9).

    .venv/bin/python combine.py reports/a reports/b reports/c

Every run is listed, a failed one too. Exit codes are those of run.py, for the
worst of the runs, and 2 if the runs do not belong together.
"""

import argparse
import json
import statistics
import sys
from pathlib import Path

from common import render
from common.verdict import EXIT_CODES, Verdict

HERE = Path(__file__).resolve().parent
SAME = ("scenario", "variant", "profile", "host", "users", "stock", "duration_s", "workers")


def figures(summary):
    """The figures of one run by name. None where a run did not measure one."""
    found = {"oversell units": (summary["sales"] or {}).get("oversell_units")}
    useful, measured = summary.get("useful") or {}, summary.get("metrics")
    found |= {"reservations/s": useful.get("reservations_per_s"), "confirmed orders/s": useful.get("orders_confirmed_per_s")}
    if not measured:
        return found
    for route, m in {"all": measured["overall"], **measured["routes"]}.items():
        found |= {f"{route}: RPS sustained": m["rps_sustained"], f"{route}: RPS peak": m["rps_peak"],
                  f"{route}: technical error rate": m["technical_error_rate"]}
        found |= {f"{route}: {p} ms{suffix}": m["latency_ms"][kind][p]
                  for kind, suffix in (("all", ""), ("success", " of successes")) for p in ("p50", "p95", "p99")}
    return found


def combine(summaries):
    if len(summaries) < 2:
        raise ValueError("name at least two runs")
    for name in SAME:
        if len({s["settings"].get(name) for s in summaries}) > 1:
            raise ValueError(f"the runs differ in {name}")
    stores = [store for s in summaries for store in {pair["store_id"] for pair in s["dataset"]}]
    if len({s["run_id"] for s in summaries}) < len(summaries) or len(set(stores)) < len(stores):
        raise ValueError("each run needs an ID and fixtures of its own")
    runs = [{"run_id": s["run_id"], "verdict": s["verdict"], "started_at": s["settings"].get("started_at"),
             "measurement_limited": s["measurement_limited"], "figures": figures(s)} for s in summaries]
    median = {}
    for name in dict.fromkeys(name for run in runs for name in run["figures"]):
        values = [run["figures"][name] for run in runs if run["figures"].get(name) is not None]
        median[name] = {"value": statistics.median(values) if values else None, "runs": len(values)}
    return {
        "run_id": f"combined-{summaries[0]['run_id']}"[:60],
        "label": summaries[0]["label"],
        "verdict": str(max(Verdict[s["verdict"].upper()] for s in summaries)),
        "settings": {name: summaries[0]["settings"].get(name) for name in SAME},
        "runs": runs,
        "median": median,
        "limitations": [f"{s['run_id']}: {line}" for s in summaries for line in s["limitations"]],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("runs", nargs="+", type=Path, help="report directories of the runs")
    parser.add_argument("--out", type=Path, help="default reports/combined-<first run ID>")
    options = parser.parse_args()
    try:
        summary = combine([json.loads((run / "summary.json").read_text()) for run in options.runs])
        out = options.out or HERE / "reports" / summary["run_id"]
        out.mkdir(parents=True)
    except (OSError, ValueError, KeyError) as problem:
        parser.error(f"cannot combine: {problem}")
    (out / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    (out / "report.md").write_text(render.combined(summary))
    print(f"{summary['verdict']}. {summary['label']}\n{out / 'report.md'}")
    return EXIT_CODES[Verdict[summary["verdict"].upper()]]


if __name__ == "__main__":
    sys.exit(main())
