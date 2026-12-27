# Load tests

One command runs a scenario of [Flow 10](../../docs/flows/10-load-testing-and-evaluation.md)
against any address and says whether it passed:

```sh
export HOST=https://blinkut.example.com
export AUDIT='ssh operator@blinkut.example.com audit'  # See "The audit".
make load SCENARIO=smoke PROFILE=small
make load SCENARIO=hot-sku PROFILE=small
make load SCENARIO=hot-sku PROFILE=standard USERS=5000 STOCK=100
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

- `smoke` needs a deployment with `MOCK_PAYMENT_PROFILE=success`.
- `hot-sku` runs twice, each time at a new store: with an ordinary product, then
  with an active flash product that goes through the waiting room. `VARIANT=ordinary`
  or `VARIANT=flash` runs one. The flash product is `product-01`, which `make seed`
  creates, or `FLASH_PRODUCT`.

Other settings: `USERS`, `STOCK`, `DURATION_S`, `SEED`, `RUN_ID` (must be new),
`REVISION` (deployed commit, for the report), `REPORTS` (directory), `WINDOW_S`,
`REQUEST_TIMEOUT_S`, `BARRIER_TIMEOUT_S` and `DRAIN_S`.

## The audit

A run passes only if the database confirms what customers were told. `AUDIT` is
a command that runs [`cmd/audit`](../../cmd/audit/main.go) where the database is
reachable, for example over SSH. `-pair store/product` arguments are added to it, and
it prints JSON. It is run before the customers start and after they stop, which
must be before the first Reservation expires (5 minutes).

If `AUDIT` is not set but `DATABASE_URL` is, the run uses `go run ./cmd/audit`.
With neither, the verdict is inconclusive. Locust never receives the
credentials: it starts with an environment of its own.

## Local stack

`make load-local` starts an isolated system with two replicas of each service
and runs every scenario at `small`. It needs Docker. Its reports go to
`BLINKUT_LOAD_REPORTS` (an absolute path) if set, and are otherwise deleted. A
run against a private or loopback address is labelled local. It proves the
scripts and the checks and is never M6 evidence.

`make test-load` runs the unit tests, without Docker.

## Reports

`reports/<run-id>/` is ignored by Git:

- `report.md` and `summary.json`: verdict, checks, sales, refusals and figures.
- `shard-*.jsonl`: every attempt and outcome. All figures come from these.
- `audit-opening.json`, `audit-closing.json`, `settings.json`, `fixture.json`.
- `locust.html`, `locust_*.csv`, `locust.log`: Locust's own output. It also counts
  requests outside the measured interval, such as the replays of a keyed request.
