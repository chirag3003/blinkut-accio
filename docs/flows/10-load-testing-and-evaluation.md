# Flow 10 — Load testing, chaos and evaluation

[All flows](README.md) · **Design finalized** · Built and rehearsed locally; not yet proven on the deployment

Use **Python and Locust** against the public HTTPS deployment. The primary
correctness result is the number of excess units promised for one product at
one store. The primary performance result is sustained throughput and latency
for a mixed customer journey. Publish both; fast rejections are not sales.

This is the test specification, not a benchmark report. All workloads and
thresholds below are initial settings. [M6](../brief.md#mandatory) requires
actual deployed results and a smaller reproducible run.

**Status:** the Locust scripts, audit and fault commands are built and run
against local stacks. No deployed measurement exists yet: see the
[runbook](../runbook.md#7-load-runs).

![Flow 10 load testing, fault exercises and oversell audit architecture showing the run.py coordinator setting up fixtures and running Locust workers against Caddy, Gateway, Blinkut services and PostgreSQL, host fault commands for slow Inventory and consumer kill, read-only opening and closing cmd/audit snapshots, and report.py proving zero oversell before publishing reports.](../architecture/10-load-testing-and-evaluation.svg)

## 10.1 Scenarios

Run each scenario independently, with a new run ID and isolated fixtures.
Use an external generator, not the [Swarm host](09-deployment-and-infrastructure.md).
Use Locust's UI for exploration and headless runs for published evidence.

| Scenario | Workload | Primary evidence |
| --- | --- | --- |
| `smoke` | Check health and catalog, reserve one unit, check out and poll with deterministic payment success. | Contracts, correlation, projection and confirmation work before load. |
| `catalog` | Repeated explicit-store product listings across seeded stores. Separate cold and warm cache windows. | Successful reads/s, p95, cache hits and IP throttling. |
| `hot-sku` | One synchronized reservation journey per distinct customer, one store, one product, quantity one. Run both variants in §10.3. | Unique units promised, sellout, queue pressure and zero oversell. |
| `distributed` | Spread customers evenly over distinct seeded pairs. Reserve, verify, then explicitly cancel before the next cycle. | Reservation throughput away from a single hot row. Report cancellation traffic separately. |
| `checkout` | Start with valid prepared reservations. Initiate once per reservation, retry with the same key when needed and poll. | Initiation latency, confirmation time, duplicate effects and final outcomes. |
| `spike` | Abruptly raise demand on a flash product alongside independent catalog readers, then reduce load. | Admission, bounded queues, browsing and time to recovery. |
| `soak` | Maintain a stable mix of browsing and reserve/cancel cycles. Include a bounded checkout cohort. | Pool waits, memory growth, backlog, expiry and recovery over time. |
| `mixed` | Browse, reserve, wait or stop on shortage, initiate checkout and follow the order. | End-to-end throughput and correctness with realistic contention. |

## 10.2 Locust workload model

Locust normally runs a closed loop. A slower response delays that customer's
next request. **Concurrent customers and spawn rate are inputs, not RPS.**
Use `LoadTestShape` for staged concurrency. Record actual customer counts,
spawn timing, achieved HTTP RPS, completed journeys/s, generator CPU, memory
and network saturation. Do not claim a fixed arrival rate.

### 10.2.1 Profiles

Each cell is **peak concurrent customers / measured duration**. For hot SKU,
the second number is **opening stock** instead. The agreed profiles are
configurable; preserve the exact resolved values with every report.

| Scenario | Small | Standard | Stress |
| --- | ---: | ---: | ---: |
| Smoke | 5 / 15 s | 10 / 30 s | — |
| Catalog | 100 / 30 s | 1,000 / 3 min | 5,000 / 5 min |
| Hot SKU | 100 / 10 units | 1,000 / 100 units | 10,000 / 1,000 units |
| Distributed | 100 / 30 s | 1,000 / 3 min | 5,000 / 5 min |
| Checkout | 50 / 1 min | 500 / 3 min | 2,000 / 5 min |
| Spike | 200 / 1 min | 2,000 / 5 min | 10,000 / 5 min |
| Soak | 50 / 2 min | 500 / 10 min | 1,000 / 30 min |
| Mixed | 100 / 1 min | 1,000 / 5 min | 5,000 / 10 min |

- **Smoke:** one journey per customer. **Soak:** ramp before measurement,
  then hold concurrency constant. Run `small` first; advance to `standard`
  and then `stress` only with valid fixtures and generator headroom.
- **Catalog, distributed and mixed:** split the measured interval into four
  equal stages targeting 10%, 25%, 50% and 100% of peak. Ramp to each
  target in the first quarter of its stage. Report the actual plateau
  intervals separately from the transitions.
- **Spike:** hold 10% of peak for 20% of the run, target full peak within
  the next 5%, hold until 80% elapsed, then return to 10%. Reserve 20% of
  the population for browsing throughout. Record any missed ramp targets.
- **Checkout:** maintain concurrency with waves of fresh reservations.
  Prepare the first wave before timing and later waves just in time. Keep
  preparation outside checkout route statistics and report its load.
  Never queue a five-minute reservation for the entire five-minute run.
- **Mixed:** start with 60% browse-only customers, 25% reserve/cancel and
  15% full checkout. Within purchase journeys direct half to a shared flash
  pair and spread the rest over other pairs. Use a reproducible random seed
  and 0.5–2 s browsing pauses. These are customer weights, not HTTP shares.
  Report the observed route mix, stock depletion time and completed orders.
- **Hot SKU:** prepare all credentials and clients before opening a barrier.
  In distributed mode, wait for the expected workers, assign disjoint customer
  ranges, collect ready acknowledgements and send one coordinated start.
  Record first-request dispatch spread, not a claim of perfect simultaneity.
  An incomplete barrier or missing worker invalidates the run. No replacement
  arrivals after a customer finishes. Use a 120 s attempt window and complete
  the audit before the first reservation expires.

### Request discipline

Use the [public contract](../openapi.yaml) and normal admission controls.
Group dynamic URLs by route template. Preserve each customer's token,
request body, optional reservation key and required checkout key across
retries. Record initial attempts and retries separately.

| Response | Action |
| --- | --- |
| `200` | Validate required fields and record IDs before advancing. A malformed success is a contract failure. |
| `409 INSUFFICIENT_STOCK` | End this reservation journey. A different `409` must be classified by its code. |
| `409 CHECKOUT_IN_PROGRESS` | Wait as instructed and repeat the original key and payload. |
| `429` | Require `Retry-After`; separate `WAITING_ROOM`, `RATE_LIMIT_EXCEEDED` and `SERVICE_OVERLOADED`. Wait at least that long with small positive jitter, then retry within the journey deadline. |
| Timeout, transport failure or `5xx` | Record the failure even if recovery succeeds. Reconcile an ambiguous write by replaying the same keyed request, at most twice with backoff, honoring `Retry-After`. Never assume sellout or create a new payment attempt. |
| Other response | Fail the check unless this is the explicit expectation of a negative test. |

Cap retries by the scenario deadline. Report exhausted retries, queue
abandonment and unknown outcomes; never convert them to sold-out results.
Stop new arrivals at the end of a timed stage sequence. Drain in-flight
work separately so polling and recovery do not inflate measured throughput.

## 10.3 Fixtures and authentication

1. Record the deployed revision, configuration, UTC start, run ID, profile,
   generator version and random seed. Verify public TLS, health, evaluation
   mode and readiness. Use a dedicated evaluation environment and keep seed
   traffic, warm-up, reconciliation and cleanup outside measured statistics.
2. For hot SKU, create a **new store ID per run and variant**. Call
   `POST /api/eval/setup` once per test pair before contention. Verify
   `users` contains exactly the requested number of distinct `{id, token}`
   entries. A setup failure aborts the run. Do not reseed an active pair.
3. Use a new product ID for the **ordinary** variant. [Catalog creates it
   with `is_flash_sale=false`](../../services/catalog/db/queries/catalog.sql).
   This measures stock contention without the flash waiting room. Repeat on
   a fresh store with an existing active flash product such as `product-01`
   for the **flash** variant. Setup preserves existing product metadata.
   Verify the flag before each run; only the flash variant exercises queue
   admission. Use explicit IDs so neither variant reroutes.
4. For distributed tests use the [bootstrap dataset](09-deployment-and-infrastructure.md#99-migrations-and-initialization)
   or isolated equivalents. Size stock and the prepared pool for the
   intended workload. For throughput tests use separate fixtures with enough
   stock; label a depleted interval separately. Never replenish the hot
   correctness fixture during measurement.
5. Issue additional evaluation credentials through **separate zero-stock
   token fixtures**, as in the [existing drill](../../tests/integration/drill_test.go).
   Evaluation sessions have no refresh token. Rotate cohorts before the
   configured access TTL (default 15 min), initially every 10 min for a
   30-minute soak. Give new journeys fresh identities, finish existing
   journeys with their original identity and stop assigning work without
   sufficient remaining token lifetime. Reconcile any unresolved orders
   through the operator audit. Never switch identity mid-order.
6. Preserve normal per-customer and public IP limits. Record the number of
   real generator source IPs; do not spoof proxy headers. Report any catalog
   IP ceiling separately from service saturation. Redact credentials, JWTs,
   callback secrets and setup response bodies from all evidence.

Example ordinary small-run setup, with a fresh suffix on each execution:

```json
{"store_id":"load-run42-a","product_id":"load-run42-p","stock":10,"users":100}
```

```json
{"store_id":"load-run42-a","product_id":"load-run42-p","qty":1}
```

## 10.4 Proving zero oversell

Run the synchronized test **without checkout, cancellation, restocking,
quantity changes or expiry** until the audit is complete. Each distinct
customer submits exactly one logical request for one unit. Exercise the
evaluator's minimal unkeyed request as well as keyed retries in a separate
idempotency case. Do not replay an ambiguous unkeyed write after expiry.

Record opening quantity `S` from the authoritative row, with `reserved=0`
and `sold=0`. The generator records each successful `reservation_id`, its
owner and quantity. Deduplicate retries by ID, not by customer: two distinct
reservations for one customer are a failure. Reconcile responses lost in
transit. Stop writers and use a read-only, consistent Inventory snapshot
on the deployment host. Do not expose PostgreSQL or give Locust database
credentials.

```sql
SELECT s.total_stocked, s.available, s.reserved, s.sold,
       COALESCE(SUM(r.qty) FILTER
         (WHERE r.status IN ('ACTIVE', 'PAYMENT_PENDING')), 0) AS live_units,
       COALESCE(SUM(r.qty) FILTER
         (WHERE r.status = 'CONFIRMED'), 0) AS confirmed_units
FROM inventory.stocks s
LEFT JOIN inventory.reservations r USING (store_id, product_id)
WHERE s.store_id = $1 AND s.product_id = $2
GROUP BY s.total_stocked, s.available, s.reserved, s.sold;
```

In the same snapshot compare individual reservation IDs, customer IDs,
quantities and states to the client observations. Check:

- Exactly one stock row; nonnegative counters; `available + reserved + sold
  = total_stocked = S`. Live units equal `reserved`; confirmed units equal
  `sold`. No expired or released rows in this isolated window.
- `client_excess = max(0, distinct acknowledged reservation units − S)`.
  `database_excess = max(0, live_units + confirmed_units − S)`.
  Report both and **oversell units = max(client_excess, database_excess)**.
  These are two observations of the same inventory; never add them together.
- **Pass only if** oversell is zero, every response reconciles, all customers
  have a recorded outcome, all `S` units were secured by distinct customers,
  and no unexpected mutation occurred. Show all rejections, unresolved calls
  and retries. Zero successful reservations cannot pass. Fail or mark
  inconclusive if missing the audit, the barrier, the deadline or a full
  sellout. A public-only rerun reports client evidence, not a verified DB pass.
- For the standard run, the expected result is **100 distinct successful
  units from 1,000 competing customers**. This is a target, not measured data.

For longer scenarios, compare the same invariants per pair while accounting
for initial balances and intentional restocks. Confirm that every confirmed
order maps to one confirmed reservation of matching quantity. Never compare
cumulative historical reservations to opening stock after legitimate
Reservation Releases or expiries; those units can be reserved again.

## 10.5 Measurement and pass criteria

Report end-to-end client results and compare the same time interval with
[Gateway RED metrics](08-observability-and-ai-ops.md#85-red-metrics).
Record the following per scenario, stage, route and overall:

| Metric | Definition |
| --- | --- |
| HTTP RPS | Completed measured HTTP attempts divided by measured seconds, including retries and polling. Show peak and sustained rates separately. |
| Latency | p50, p95 and p99 in milliseconds for all responses and separately for successes. Compute from merged observations or histograms, never average worker percentiles. |
| Technical error rate | `(5xx responses + transport failures) / all measured attempts`, counting each attempt once. Also report HTTP-only `5xx / completed HTTP responses` for dashboard comparison. |
| Other failures | Raw Locust failure rate, raw non-2xx share, status/code counts, contract failures, rejected attempts and unfinished journeys. Never hide errors by marking every `409` or `429` successful. |
| Useful throughput | Distinct reservations created/s and orders confirmed/s, excluding replays. Report queue waits and initiation-to-confirmation duration separately. |
| Correctness | Excess units, unmatched IDs, invariant violations, duplicate orders, captures or refunds, terminal outcomes and projection lag. |

Use `catch_response` for scenario-aware checks. Track raw response categories
independently of Locust's pass/fail flag. An expected sold-out response or
valid queue response is a protocol outcome, not a completed purchase.

**Mandatory gates:** zero excess units, invariant violations, duplicate
business effects and invalid successful payloads. Fail on unauthorized
cross-customer access or unaccounted financial outcomes. A missing result
is not zero. A failed correctness gate stops escalation.

**Initial performance targets** for healthy standard plateaus: technical
error rate below 1%, successful catalog p95 ≤ 250 ms, reservation p95
≤ 500 ms, checkout initiation p95 ≤ 1 s and stock projection p95 ≤ 5 s.
Report target misses even when correctness passes. For stress and fault
windows identify the first saturation point and recovery rather than applying
healthy steady-state targets. A plateau dominated by rejection or exhausted
stock does not establish sustainable purchase capacity.

The brief's historical 3,000 requests/s refers to checkout. Only compare
with sustained **checkout initiation** traffic for a comparable workload,
not aggregate browsing, retries or polls. Never promise a rate before a run.

## 10.6 Checkout and payment correctness

Use [Flow 05](05-checkout-and-payments.md) profiles on an isolated deployment.
Use `success` for baselines, `mixed` for realistic runs and named fault
profiles for reproducible checks. Record effective delays, deadline, failure
configuration and any overrides. Poll `GET /api/orders/:id` about every
2 s with jitter, respecting `Retry-After`. Keep poll traffic out of checkout
initiation metrics. Drain past the configured payment deadline as needed;
bound the audit window and report unresolved work.

| Test | Required result |
| --- | --- |
| Concurrent same-key `POST /api/checkout` and lost response | One order and payment attempt; retry returns that order or `CHECKOUT_IN_PROGRESS` until ready. |
| Same key, different reservation | Conflict; no second payment. |
| Delayed success or duplicate delivery | `CONFIRMED` only after matching Inventory confirmation, one sold movement and one accepted effect. |
| Failure before reservation expiry | Original remaining TTL preserved; deliberate payment retry uses a new key on the same order. |
| Missing callback or timeout | Reconciliation recovers known outcomes; unresolved payment follows the deadline. No refund based only on an ambiguous timeout. |
| Late capture after stock has returned | No resurrection or second sale; one full refund if unfulfillable. |
| Invalid signature, stale timestamp, replay | Invalid callbacks rejected without state changes; accepted duplicate has no second effect. Use controlled `manual` delivery for signed test cases. |

Compare service-owned read-only audit outputs by reservation, order and
payment attempt ID outside the request path. Verify provider captures,
refunds, inbox effects and Inventory transitions, not just the order status.
Do not publish secrets or add public diagnostic routes.

## 10.7 Graceful degradation

Maintain independent guest catalog traffic throughout each experiment.
Compare a healthy baseline, a recorded fault interval and recovery under
the same load. Change one dependency at a time. Mark intentional faults
separately from headline benchmarks.

| Fault | Expected behaviour |
| --- | --- |
| Slow Inventory | Explicit-store browsing remains usable without a synchronous stock lookup. Report successful reads/s and p95. Stale stock becomes `UNKNOWN` under the existing freshness policy. |
| Reservation saturation | Bounded queues, appropriate `429` codes and retry delays; payments, expiry and polling retain capacity. |
| Redis unavailable | Bounded guest reads for explicit stores; GEO and unsafe authenticated requests fail closed. No admission bypass. Verify revocation recovery before normal access. |
| RabbitMQ unavailable | Committed mutations retain outbox records. Verify backlog growth, recovery, ordered versions and convergence after reconnect. |
| Collector interrupted | API traffic and payments continue. Record any lost telemetry and recovery of collection. |

For healthy dependencies target baseline performance again within 60 s
after fault removal, recording actual time to recovery. Track backlog drain
separately until convergence or a declared experiment timeout.

## 10.8 Chaos and consumer recovery

First run `make drill` for the existing [isolated integration drill](../../tests/integration/drill_test.go).
It uses shortened timers and is not deployed Locust evidence. For the
deployed G1 exercise use an isolated test window and an operator-controlled
fault action, never a public kill endpoint.

1. Start mixed traffic. Record active Catalog stock projector, checkpoint,
   latest published stock version and current projected version.
2. While mutations are in flight, terminate the task actually consuming
   the stock stream. Record its task ID and timestamp; keep the other
   Catalog replica and the generator running.
3. Observe standby takeover or Swarm replacement, checkpoint resumption,
   lag and any duplicate deliveries. Continue generating stock changes.
4. Stop new mutations. Verify checkpoint progress, final projected values
   and versions against Inventory, no duplicate business effect and usable
   catalog reads. Fail if the intended consumer was not interrupted or
   convergence cannot be established.
5. Restore test settings even on failure. Save the timeline, before/after
   evidence and recovery duration. Separately demonstrate targeted dead-letter
   inspection and replay with a controlled fixture and the existing tools.

Use the Inventory slowdown for [M7 investigation](08-observability-and-ai-ops.md#813-ai-ops-investigation).
Ask the copilot to explain the observed spike without revealing the injected
cause, then compare its evidence with the operator timeline.

## 10.9 Reproducibility and reports

Planned files under `tests/load/`: `locustfile.py`, pinned `requirements.txt`,
`scenarios/`, `common/` for fixtures, authentication, checks and reporting,
and a README with local, distributed and headless instructions. Keep raw
reports in an ignored `reports/<run-id>/` directory. Publish sanitized
evidence under `docs/results/<run-id>/`. Proposed Makefile interface:

```bash
export HOST=https://blinkut.example.com
make load SCENARIO=smoke PROFILE=small
make load SCENARIO=hot-sku PROFILE=small
make load SCENARIO=hot-sku PROFILE=standard USERS=5000 STOCK=100
make load SCENARIO=mixed PROFILE=standard
make load SCENARIO=spike PROFILE=stress
```

Replace the deployment placeholder before running. Validate positive
overrides and demand greater than supply for hot SKU. Use Locust CSV,
full history and HTML output plus a machine-readable business summary and
operator audit. Merge worker observations by run ID, fail on missing shards
and exit nonzero for failed gates or inconclusive verification.

Publish commit, date and UTC interval, host and generator specifications,
worker count, replica counts, limits, payment profile, dataset, warm-up,
measurement and drain windows, commands, actual concurrency and dispatch
spread, all §10.5 metrics, oversell calculation, resource graphs and
limitations. Include failed stages, not just the best interval. Repeat
the standard hot SKU and mixed benchmarks three times with fresh fixtures;
publish each result and the median across runs. Report generator saturation
as a measurement limitation, not a backend capacity limit.

## 10.10 Submission checklist

- [ ] Public repository, reachable HTTPS deployment and exact deployed SHA.
- [ ] [OpenAPI](../openapi.yaml), [event contracts](../events.md), architecture,
      setup instructions and enabled [evaluation hooks](../brief.md#test-hooks).
- [ ] Existing tests, smoke and smaller evaluator-compatible Locust rerun pass.
- [ ] Deployed report includes RPS, p95, error rate, raw status breakdown,
      stock audit and an explicit measured oversell count.
- [ ] Demonstrate idempotent checkout, delayed signed callbacks, compensation,
      catalog freshness and continued browsing during Inventory slowdown.
- [ ] SigNoz dashboards, correlated logs and evidence-backed MCP investigation.
- [ ] Consumer interruption and recovery timeline, dead-letter replay and
      nearest-store demonstration.
- [ ] Explain consistency boundaries, last-unit race, RabbitMQ trade-offs
      and the first observed bottleneck; distinguish 10× projections from data.
