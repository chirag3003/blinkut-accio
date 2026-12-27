# Flow 08 — Observability, SigNoz Cloud and AI operations

[All flows](README.md) · **Design finalized** · Built and rehearsed locally; not yet proven on the deployment

An operator must be able to answer [M7](../brief.md): **“Why did checkout
errors spike at 20:03?”** Start with the rate, errors and duration (RED)
dashboard, identify the failing operation, then follow correlated logs,
traces and dependency metrics. A successful checkout HTTP response means
initiation succeeded; it does not prove the order was confirmed.

**Existing foundation:** [OTLP export](../../internal/telemetry/otel.go),
[HTTP tracing, correlation and duration](../../internal/telemetry/http.go),
JSON stdout logs and service-specific instruments. The policies, additional
instruments, deployment assets and investigation below are the design.

**Status:** instrumentation, the Collector, dashboards, alert rules and their
loader are built, and collection is rehearsed against a local stand-in. SigNoz
Cloud, the alert email and the MCP investigation are still to be proven, with the
[runbook](../runbook.md#6-monitoring-optional).
No new customer endpoint, database schema or domain event is required.

## 8.1–8.2 SigNoz Cloud and collection

```mermaid
flowchart LR
    subgraph EC2[EC2 / Docker Swarm]
        Apps[Gateway, Inventory, Checkout, Catalog, Notification] -->|OTLP/HTTP metrics and traces| C[OpenTelemetry Collector Contrib]
        Apps -->|JSON stdout| D[Docker json-file]
        D -->|filelog| C
        Infra[Host, PostgreSQL, Redis, RabbitMQ] -->|Infrastructure metrics| C
    end
    C -->|OTLP over TLS| S[SigNoz Cloud]
    S -->|Firing and resolved alerts| E[Operator email]
    A[Operator AI client] -->|Investigation tools| M[Hosted SigNoz MCP]
    M -->|Queries| S
```

Run one Collector as a Swarm service on the application host. Point
`OTEL_EXPORTER_OTLP_ENDPOINT` at its private OTLP/HTTP receiver. Only the
Collector needs the regional ingestion endpoint and ingestion key. Supply
the key as a deployment secret, separate from MCP query credentials.

Batch and compress exports. Bound memory, queues, retry time and shutdown
flushes. If export falls behind, report failures and drops; never wait for
SigNoz acknowledgement on a customer request, stock transaction or payment
workflow. A Collector restart may lose buffered spans. Monitor the Collector
as well as the application.

## 8.3–8.4 Logs and correlation

Write structured `slog` JSON to stdout. The Collector reads Docker JSON
files through read-only mounts, decodes the Docker envelope and application
record, and maps timestamps, severity, service, trace and span identifiers.
Persist file offsets outside the Collector container. Use one export path
per record to avoid duplicates. Identify infrastructure logs separately.

| Boundary | Correlation rule |
| --- | --- |
| Public HTTP | Accept a valid `X-Correlation-ID` or generate one. Return it to the caller. It is not proof of identity. |
| Internal HTTP | Propagate the correlation ID and W3C Trace Context. Create a span for each operation. |
| Outbox and RabbitMQ | Preserve `correlation_id` in the [event envelope](../events.md). Carry available trace context in message headers across the durable handoff. Restore correlation and create a consumer span. |
| Delayed webhook | Start a separate trace. After validation, associate the receipt with the persisted order, payment and attempt. |
| Saga retry, worker or replay | Restore persisted workflow correlation. Link independent executions through business IDs, even when the original trace is unavailable. |

Use `service`, environment, timestamp, severity, message, `correlation_id`,
`trace_id` and `span_id` when available. Add `reservation_id`, `order_id`,
`payment_attempt_id`, `event_id`, operation, duration and bounded error code
where relevant. Never log tokens, OTPs, cookies, signatures, secrets or raw
payment payloads. Redact at source and filter again before cloud export.

## 8.5 RED metrics

Derive request rate, status counts and p50/p95/p99 from the unsampled
`http.server.request.duration` histogram in seconds. Group by service, route
template, method and status. Use Gateway requests for external RPS; summing
internal hops would count a purchase repeatedly. Show successful-request
latencies separately so fast rejections cannot conceal slow purchases.

| Outcome | Reporting |
| --- | --- |
| Technical errors | HTTP `5xx` / all completed HTTP responses, plus raw status counts. Report transport failures separately in [Locust](10-load-testing-and-evaluation.md#105-measurement-and-pass-criteria). |
| Business conflicts | Split expected `409` outcomes such as insufficient stock, expired hold and price change by stable code. |
| Admission | Separate `RATE_LIMIT_EXCEEDED`, `WAITING_ROOM` and `SERVICE_OVERLOADED` counters; status `429` alone cannot distinguish them. |
| Business completion | Compare confirmed orders with initiated orders and track unresolved work independently of HTTP success. |

Use bounded attributes. Keep customer, reservation, order, event, trace and
correlation IDs out of metric labels. Avoid per-store-product series by
default. Preserve the same error categories in the load-test report.

## 8.6 Business and operational metrics

Count real committed transitions, not request attempts. Replaying a successful
reservation three times produces three HTTP observations and no additional
creation. Count rejections separately. Export failures can lose observations:
verify zero oversell against PostgreSQL stock and reservation records, never
by assuming a missing counter is zero.

| Area | Planned instruments |
| --- | --- |
| Inventory | Counters `inventory.reservations.{created,expired,released,confirmed,sold_out}` and `inventory.stock.invariant_violations`; gauge `inventory.reservations.active` |
| Checkout | Counters `checkout.orders.{created,confirmed}`, `checkout.payments.{failed,timed_out}`, `checkout.refunds.completed`; histograms `checkout.saga.duration` and `checkout.webhook.processing.duration` |
| [Waiting room in Inventory](../adr/0001-waiting-room-runs-in-inventory.md) | Counters `waiting_room.{joined,admitted,expired}`, gauge `waiting_room.depth`, histogram `waiting_room.wait.duration`. A membership refresh is not another join. |

Reuse existing pool, breaker, limiter, stuck-work, cache, projector, outbox
and delivery metrics. Avoid summing identical global gauges from replicas.
Measure durations in seconds. Show stale or missing observations as unknown.

## 8.7–8.8 Sampling, filtering and retention

Send candidate spans to the same Collector for tail sampling. Do not discard
them in an upstream probabilistic head sampler. Bound the decision window
and trace buffer; late spans and overload can prevent complete retention.
Keep metrics unsampled. Use the highest applicable retention target:

| Category | Trace target | Log target |
| --- | ---: | ---: |
| Technical errors or duration over 1 s | 100% | 100% |
| Successful checkout and payment workflows | 10% | 100% for business transitions; routine access policy otherwise |
| Ordinary successes | 5% | 5% |
| Expected sold-out, waiting room or rate-limit responses | 1% | 1% |
| Routine successful health checks | 0% | 0% |

Retain unexpected warnings, breaker transitions, payment and refund outcomes,
saga transitions, reservation confirmations, dead letters and recovery logs
at 100% under normal conditions. Suppress deployment debug logs. Bound
repetitive error storms and count suppressed records. Use deterministic
correlation-based selection for routine logs where possible. Trace and log
sampling are independent; one retained signal does not guarantee the other.

Use Docker `json-file` rotation with `max-size: "20m"` and `max-file: "3"`
per container. Monitor file reader lag: a rotated-away file cannot be rebuilt
from offsets. Cloud retention depends on the SigNoz plan. Measure ingestion
and dropped data during the deployed load test.

## 8.9 Dashboards

Version the following SigNoz exports under `deploy/observability/dashboards/`.
Use consistent environment and time filters so an operator can investigate
the same interval across dashboards.

| File | Panels |
| --- | --- |
| `flash-sale-overview.json` | Gateway RPS, p95, technical errors, invariant violations, reservation outcomes, waiting pressure, payment outcomes, stock availability and projection lag |
| `service-reliability.json` | RED by service and route, HTTP statuses, breakers, concurrency, queue depth and shedding |
| `checkout-health.json` | Orders created vs confirmed, pending and stuck work, payment outcomes, saga and webhook duration, refunds and reservation expiry |
| `infrastructure.json` | Host saturation, PostgreSQL locks and pools, Redis, RabbitMQ backlog, oldest unpublished event, projector lag, dead letters and Collector drops |

## 8.10 Infrastructure receivers

Use Collector Contrib receivers with least-privilege monitoring credentials
and private endpoints. Collect every **30 s locally**, **15 s in deployment**
and **5 s during load tests**. These are starting intervals.

| Receiver | Evidence |
| --- | --- |
| `hostmetrics` | Host CPU, memory, disk usage and I/O, network. Read the host's system paths through read-only mounts. |
| `postgresql` | Connections, transactions, locks, deadlocks and database size |
| `redis` | Memory, clients, command throughput, evictions and rejected connections |
| `rabbitmq` | Management API queue depth, unacknowledged messages, consumers and node memory/disk alarms |
| Collector self-telemetry | Queue utilization, failed exports, refused or dropped data |

Add application measurements for pool acquisition, Redis request latency
and stream consumer lag. Queue depth alone cannot establish projector
freshness. An unavailable receiver must not block other pipelines.

## 8.11–8.12 Alerts and email

Version rules under `deploy/observability/alerts/` in `critical.json` and
`warnings.json`. Initial thresholds follow; tune after the load test. Require
sufficient traffic for ratios and percentiles; establish the traffic floor
from measured baselines before enabling those alerts.

| Severity | Condition | Sustained for |
| --- | --- | --- |
| Critical | Any new inventory invariant violation | Immediate |
| Critical | Checkout or reservation `5xx` rate > 5%, evaluated separately | 1 min |
| Critical | Unresolved checkout work past its recovery threshold | 1 min |
| Critical | Oldest unpublished event > 60 s | 1 min |
| Critical | Host disk utilization > 90% | 2 min |
| Warning | Reservation p95 > 500 ms or checkout p95 > 1 s | 2 min |
| Warning | Catalog projection lag > 5 s | 1 min |
| Warning | PostgreSQL pool utilization > 85% | 2 min |
| Warning | Redis memory > 80% of configured limit | 2 min |
| Warning | Host CPU > 85% | 2 min |
| Warning | New dead letters detected in a one-minute window | On detection in window |
| Warning | Sustained telemetry export failures | 1 min |

Use SigNoz Cloud email directly, independent of Blinkut Notification.
Group duplicates, send when firing, repeat unresolved critical incidents
every **15 min** and warnings every **1 h**, then send recovery email.
Include environment, affected service, observed value, threshold, start
time with timezone and relevant dashboard. Keep recipients out of public
exports. Expected declines, sold-out and isolated admission responses
alone do not justify incident alerts.

## 8.13 AI ops investigation

Use the [official hosted SigNoz MCP server](https://github.com/SigNoz/signoz-mcp-server)
with an MCP-compatible AI client. No custom AI API or separate MCP service.

1. Find the account region under **Settings → Ingestion**. Configure the
   client's remote MCP URL as `https://mcp.<region>.signoz.cloud/mcp`.
2. Authenticate with the SigNoz instance URL and a dedicated query credential
   using the hosted authentication flow. Keep credentials out of Git and
   prompts. Restrict the credential and client tool allowlist to investigation;
   do not allow dashboard, alert or infrastructure changes.
3. Verify the client can retrieve a known deployed metric and its matching
   service logs. A successful connection alone does not demonstrate M7.

**Operator prompt** — supply the actual date, environment and timezone:

> Why did checkout errors spike at 20:03 IST on `<date>` in `<environment>`?
> Compare 20:00–20:05 with the preceding five minutes. Show request counts,
> 5xx rates and p95 by affected route. Separate admission rejections and
> payment declines. Follow correlated logs and available traces into Inventory
> and PostgreSQL. Check pool waits, breaker transitions and stuck sagas.
> Cite timestamps, metric values and representative IDs. Distinguish evidence
> from hypotheses, identify missing data and explain whether service recovered.

Use the [checkout saga](05-checkout-and-payments.md) and
[resilience policies](07-gateway-and-resilience.md) to interpret results.
Compare Gateway and Checkout evidence before attributing a failure to a
dependency. A 503 emitted by an open breaker may have no downstream span.
Never infer a database bottleneck from an HTTP timeout alone.

## Acceptance and evaluation evidence

| Exercise | Evidence required |
| --- | --- |
| Follow one purchase through delayed payment and notification | Linked request logs and traces, business IDs across callbacks, event correlation through RabbitMQ, no secrets |
| Replay a keyed reservation and duplicate webhook | HTTP observations increase without duplicate creation or confirmation counts |
| Overload a hot product | `409`, distinct `429` reasons and `5xx` visible separately; compare Gateway RPS and latency with Locust |
| Interrupt collection and restore it | Purchases continue, bounded buffering, observable telemetry gaps, file reading resumes from persisted offsets |
| Import dashboards and exercise an alert | Panels populate for the deployed environment; capture firing and resolved email |
| Inject controlled Inventory latency, then restore it | Save the actual incident timeline, baseline, measured impact, MCP prompt and answer, supporting log/metric references and recovery evidence. Compare with the injected cause. |

The incident exercise has not been run. Publish a sanitized transcript and dashboard
evidence from the deployment; example numbers are not evaluation results.
