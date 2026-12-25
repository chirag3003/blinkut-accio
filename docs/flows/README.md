# Feature flows

This index tracks finalized Blinkut user flows and their backend designs.
Start with the [system overview diagram](../architecture/00-system-overview.svg).

| Flow | Scope | Implementation |
| --- | --- | --- |
| [01 — Authentication and onboarding](01-authentication.md) ([diagram](../architecture/01-authentication.svg)) | Guest access, OTP, JWT/JWKS, device sessions, revocation and evaluation setup | Implemented except per-customer rate limits (#28) |
| [02 — Location and store discovery](02-location-and-store-discovery.md) ([diagram](../architecture/02-location-and-store-discovery.svg)) | Serviceability, shared Redis index, nearest-store allocation and cart revalidation | Implemented |
| [03 — Product catalog, CQRS and caching](03-catalog-and-cqrs.md) ([diagram](../architecture/03-catalog-and-cqrs.svg)) | Product listings, pricing, projections, caching, failover and replay | Implemented |
| [04 — Inventory and reservations](04-inventory-and-reservations.md) ([diagram](../architecture/04-inventory-and-reservations.svg)) | Zero oversell, reservation-based cart, expiry, payment handoff and stock release | Implemented |
| [05 — Checkout saga, orders and payments](05-checkout-and-payments.md) ([diagram](../architecture/05-checkout-and-payments.svg)) | Idempotent checkout, mock payments, signed webhooks, reconciliation, refunds and order events | Implemented |
| [06 — RabbitMQ, transactional outbox and notifications](06-rabbitmq-outbox-and-notifications.md) ([diagram](../architecture/06-rabbitmq-outbox-and-notifications.svg)) | Ordered publication, replay, snapshot recovery, dead letters, notification delivery and selective degradation | Implemented |
| [07 — API Gateway and resilience](07-gateway-and-resilience.md) ([diagram](../architecture/07-gateway-and-resilience.svg)) | Route limits, flash-sale waiting rooms, load shedding, pool isolation, circuit breakers, retries and Redis degradation | Implemented |

Add one file per agreed flow using `NN-short-name.md` and link it here.
Include the user journey, API contract, service interactions, data changes,
events, failure handling and acceptance tests where applicable.

[Project overview](../../README.md) · [OpenAPI](../openapi.yaml) · [Event contracts](../events.md)
