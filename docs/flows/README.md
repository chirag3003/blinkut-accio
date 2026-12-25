# Feature flows

This index tracks finalized Blinkut user flows and their backend designs.

| Flow | Scope | Implementation |
| --- | --- | --- |
| [01 — Authentication and onboarding](01-authentication.md) | Guest access, OTP, JWT/JWKS, device sessions, revocation and evaluation setup | Pending |
| [02 — Location and store discovery](02-location-and-store-discovery.md) | Serviceability, shared Redis index, nearest-store allocation and cart revalidation | Pending |
| [03 — Product catalog, CQRS and caching](03-catalog-and-cqrs.md) | Product listings, pricing, projections, caching, failover and replay | Pending |
| [04 — Inventory and reservations](04-inventory-and-reservations.md) | Zero oversell, reservation-based cart, expiry, payment handoff and stock release | Pending |

Add one file per agreed flow using `NN-short-name.md` and link it here.
Include the user journey, API contract, service interactions, data changes,
events, failure handling and acceptance tests where applicable.

[Project overview](../../README.md) · [OpenAPI](../openapi.yaml) · [Event contracts](../events.md)
