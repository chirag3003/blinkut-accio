# Feature flows

This index tracks finalized Blinkut user flows and their backend designs.
Start with the [architecture](../../ARCHITECTURE.md). There is also a
[system overview diagram](../architecture/00-system-overview.svg).

| Flow | Scope | Implementation |
| --- | --- | --- |
| [01 — Authentication and onboarding](01-authentication.md) ([diagram](../architecture/01-authentication.svg)) | Guest access, OTP, JWT/JWKS, device sessions, revocation and evaluation setup | Implemented |
| [02 — Location and store discovery](02-location-and-store-discovery.md) ([diagram](../architecture/02-location-and-store-discovery.svg)) | Serviceability, shared Redis index, nearest-store allocation and cart revalidation | Implemented |
| [03 — Product catalog, CQRS and caching](03-catalog-and-cqrs.md) ([diagram](../architecture/03-catalog-and-cqrs.svg)) | Product listings, pricing, projections, caching, failover and replay | Implemented |
| [04 — Inventory and reservations](04-inventory-and-reservations.md) ([diagram](../architecture/04-inventory-and-reservations.svg)) | Zero oversell, reservation-based cart, expiry, payment handoff and stock release | Implemented |
| [05 — Checkout saga, orders and payments](05-checkout-and-payments.md) ([diagram](../architecture/05-checkout-and-payments.svg)) | Idempotent checkout, mock payments, signed webhooks, reconciliation, refunds and order events | Implemented |
| [06 — RabbitMQ, transactional outbox and notifications](06-rabbitmq-outbox-and-notifications.md) ([diagram](../architecture/06-rabbitmq-outbox-and-notifications.svg)) | Ordered publication, replay, snapshot recovery, dead letters, notification delivery and selective degradation | Implemented |
| [07 — API Gateway and resilience](07-gateway-and-resilience.md) ([diagram](../architecture/07-gateway-and-resilience.svg)) | Route limits, flash-sale waiting rooms, load shedding, pool isolation, circuit breakers, retries and Redis degradation | Implemented |
| [08 — Observability and AI ops](08-observability-and-ai-ops.md) ([diagram](../architecture/08-observability-and-ai-ops.svg)) | Correlated telemetry, SigNoz Cloud dashboards, alerts and hosted MCP incident investigation | Built and rehearsed locally; SigNoz Cloud and investigation not yet proven |
| [09 — Deployment and infrastructure](09-deployment-and-infrastructure.md) ([diagram](../architecture/09-deployment-and-infrastructure.svg)) | EC2 Swarm, Caddy, secrets, backups, migrations, CI, verified releases and rollback | Built and rehearsed locally, not yet proven on EC2; automatic deploy and rollback not built |
| [10 — Load testing, chaos and evaluation](10-load-testing-and-evaluation.md) ([diagram](../architecture/10-load-testing-and-evaluation.svg)) | Locust profiles, stock and payment reconciliation, degradation, recovery and reproducible deployed evidence | Built and rehearsed locally; no deployed results yet |

The [runbook](../runbook.md) lists the evidence still to capture on the
deployment, and [test coverage](../test-coverage.md) maps the acceptance checks.

Add one file per agreed flow using `NN-short-name.md` and link it here.
Include the user journey, API contract, service interactions, data changes,
events, failure handling and acceptance tests where applicable.

[Project overview](../../README.md) · [OpenAPI](../openapi.yaml) · [Event contracts](../events.md)
