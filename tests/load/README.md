# Load tests

One command runs a scenario of [Flow 10](../../docs/flows/10-load-testing-and-evaluation.md)
against any address and says whether it passed:

```sh
export HOST=https://blinkut.example.com
export AUDIT='ssh operator@blinkut.example.com audit'  # See "The audit".
make load SCENARIO=smoke PROFILE=small
make load SCENARIO=hot-sku PROFILE=small
make load SCENARIO=hot-sku PROFILE=standard USERS=5000 STOCK=100
make load SCENARIO=mixed PROFILE=standard
```

It needs [uv](https://docs.astral.sh/uv/), which installs the pinned packages in
`tests/load/.venv`, and a Gateway with `EVAL_ENABLED=true`. Without uv, install
`requirements.txt` in a virtual environment and run `python tests/load/run.py`,
which takes the same settings as options (`--help`).

| Exit code of `run.py` | Verdict |
| ---: | --- |
| 0 | passed |
| 1 | failed: a unit was oversold, or another check was broken |
| 2 | the settings are invalid, and nothing ran |
| 3 | inconclusive: evidence is missing, so it proves nothing |

## Scenarios

| Scenario | Small | Standard | Stress |
| --- | --- | --- | --- |
| `smoke` | 5 customers | 10 customers | none |
| `hot-sku` | 100 customers, 10 units | 1,000 customers, 100 units | 10,000 customers, 1,000 units |
| `checkout` | 50 customers, 1 min | 500 customers, 3 min | 2,000 customers, 5 min |
| `mixed` | 100 customers, 1 min | 1,000 customers, 5 min | 5,000 customers, 10 min |

- `smoke` needs a deployment with `MOCK_PAYMENT_PROFILE=success`.
- `hot-sku` runs twice, each time at a new store: with an ordinary product, then
  with an active flash product that goes through the waiting room. `VARIANT=ordinary`
  or `VARIANT=flash` runs one. The flash product is `product-01`, which `make seed`
  creates, or `FLASH_PRODUCT`.
- `checkout` makes each customer pay for one reservation after another at one
  ordinary product. Each reservation is made just in time (the first before
  timing) and is reported under Preparation, not with the checkout figures.
  `STOCK` must last the run, or it is inconclusive.
- `mixed` keeps 60% of customers browsing, 25% reserving and cancelling and 15%
  buying, in four stages of 10, 25, 50 and 100%. Half of the purchase journeys go
  to one flash pair and the rest to four ordinary ones; `STOCK` is the units of
  each pair, small enough to sell out. `SEED` repeats each customer's choices and
  pauses.
- Use `MOCK_PAYMENT_PROFILE=success` for baselines and `mixed` for realistic
  runs, and name it as `payment_profile` in `FACTS`. The report records that, the
  scenarios that the provider ran, and the observed delays and deadline. A
  declined payment is an outcome: the customer releases the unit. An order that
  is still open after the drain (`DRAIN_S`, 60 s) makes the run inconclusive, so
  raise it for the slower fault profiles.

Other settings: `USERS`, `STOCK`, `DURATION_S`, `SEED`, `RUN_ID` (must be new),
`REVISION` (deployed commit, for the report), `REPORTS` (directory), `WINDOW_S`,
`REQUEST_TIMEOUT_S`, `BARRIER_TIMEOUT_S` and `DRAIN_S`; `WORKERS`, `FACTS` and
`SATURATION_PERCENT` below.

## Headless, or watched

Runs are headless, which is how published evidence is made. `UI=1` also serves
Locust's web UI on `http://127.0.0.1:8089` while the run lasts, for exploration.
It shows the first worker's share only.

## Several workers on one machine

One Locust process uses one CPU core. `WORKERS=4` starts four:

```sh
make load SCENARIO=hot-sku PROFILE=standard WORKERS=4
```

`run.py` gives each worker a range of customers of its own, starts them together
once every one is ready and writes what each observes to `shard-<n>.jsonl`.
Percentiles come from the attempts of all shards together. A worker that is
missing, dies or does not finish its shard makes the run inconclusive.

## Distributed: workers on other machines

`run.py` stays the coordinator. It hands tokens to workers, so it listens on
loopback: bring the other machines to it through SSH. Agree on a key, and keep
the clocks synchronized (the run is inconclusive if they are 0.5 s apart).

```sh
# Coordinator: one worker here, one elsewhere.
export LOAD_KEY=$(openssl rand -hex 16)
make load SCENARIO=hot-sku VARIANT=ordinary PROFILE=standard \
  WORKERS=2 LOCAL_WORKERS=1 COORDINATOR=127.0.0.1:5557 BARRIER_TIMEOUT_S=300

# The other machine, with the same checkout and LOAD_KEY.
ssh -fN -L 5557:127.0.0.1:5557 operator@coordinator
make load JOIN=127.0.0.1:5557
```

A joining worker waits up to `JOIN_WAIT_S` (600) for the coordinator, takes its
scenario and settings from it, and serves one run. Join one run at a time: set
`VARIANT`. `LOCAL_WORKERS=0` runs every worker elsewhere.

## Generator limits

Each worker records its CPU, its machine's CPU and memory, network bytes without
loopback, and how late its event loop wakes, every second. A worker at
`SATURATION_PERCENT` (90) of a core, of its machine or of its link, or with a
loop 500 ms late, is named under Limitations: the figures are then what the
generator could measure, not what the system can take. Use more workers or
machines. A measured interval too short to sample is reported as unknown.

## The audit

A run passes only if the database confirms what customers were told. `AUDIT` is
a command that runs [`cmd/audit`](../../cmd/audit/main.go) where the database is
reachable, for example over SSH. `-pair store/product` arguments are added to it, and
it prints JSON, with a section for Inventory and one for Checkout. It is run before the customers start and after they stop, which
for `hot-sku` and `smoke` must be before the first Reservation expires (5 minutes).

If `AUDIT` is not set but `DATABASE_URL` is, the run uses `go run ./cmd/audit`.
With neither, the verdict is inconclusive. Locust never receives the
credentials: it starts with an environment of its own.

### Against a deployment

`make prod-audit ARGS="-pair store/product"`, run on the deployment host, does
the same with the running release's tools image. From another machine, this
`AUDIT` runs it over SSH, with the checkout in `blinkut` in the operator's home:

```sh
export AUDIT="sh -c 'ssh operator@blinkut.example.com \"make -s -C blinkut prod-audit ARGS=\\\"\$*\\\"\"' audit"
```

## Fault exercises

Run on the deployment host while a load runs:

```sh
make fault-slow-inventory SECONDS=120   # Inventory answers later than callers wait
make fault-kill-consumer                # kills the Catalog replica reading stock
```

The first delays what Inventory sends to the other services (`DELAY_MS`, 4000)
and removes the delay when it ends or is interrupted. The second needs stock to
be changing. It prints a timeline and fails unless another replica takes over
and the projected stock equals Inventory's again. Neither has a switch in any
service.

## Local stack

`make load-local` starts an isolated system with two replicas of each service
and runs every scenario at `small`. It needs Docker. Its reports go to
`BLINKUT_LOAD_REPORTS` (an absolute path) if set, and are otherwise deleted. A
run against a private or loopback address is labelled local. It proves the
scripts and the checks and is never M6 evidence.

`BLINKUT_LOAD_PAYMENTS=mixed` gives the local system another payment profile
than `success`, which `smoke` needs.

`make test-load` runs the unit tests, without Docker.

## What only you know

`FACTS=facts.json` adds it to the report. Every name is optional, and those left
out are listed as not given:

```json
{
  "host": "4 vCPU, 8 GB", "replicas": "2 of each service", "limits": "as deploy/.env.example",
  "payment_profile": "success", "dataset": "bootstrap seed", "warm_up": "none", "cleanup": "none",
  "source_ips": 1, "generator": "laptop, wired", "generator_network_mbit": 1000,
  "resource_graphs": "SigNoz link or exported files", "gateway_red": "rates and p95 for the same interval",
  "notes": ""
}
```

## Repeated runs and publication

Run the standard hot SKU and mixed benchmarks three times, then:

```sh
make load-combine RUNS="tests/load/reports/a tests/load/reports/b tests/load/reports/c"
make load-publish RUN=tests/load/reports/combined-a
make load-publish RUN=tests/load/reports/a
```

Combining lists every run, failed ones too, with the median of each figure, and
refuses runs with other settings or shared fixtures. Publishing writes the
summary, the report and the generator graphs to `docs/results/<run-id>/`, with
secrets and setup responses removed. Records, audits, fixtures and logs stay
behind. Read the result before you commit it.

## Reports

`reports/<run-id>/` is ignored by Git:

- `report.md` and `summary.json`: verdict, checks, limitations, sales, refusals,
  figures by route and stage, targets and the generator.
- `resources.svg`: what each worker used over time.
- `shard-*.jsonl`: every attempt and outcome. All figures come from these.
- `audit-opening.json`, `audit-closing.json`, `settings.json`, `fixture.json`.
- `locust*.html`, `locust*.csv`, `locust*.log`: each worker's Locust output. It also
  counts requests outside the measured interval, such as the replays of a keyed request.
