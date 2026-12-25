# Blinkut — Flash Sale Backend

At 8 PM, Blinkut releases **50,000 units across 20 products and 500 dark stores**.
The previous sale oversold 9% of stock, checkout failed at 3,000 requests per
second, and customers saw availability that was minutes out of date.

The goal is **zero oversell**, even when every buyer competes for the same
product at one store. Checkout must tolerate retries and delayed payments.
Catalog reads should reflect stock changes within seconds and stay available
when inventory slows down.

**Current status:** Backend scaffold. All four Go Fiber services expose
`GET /healthz`. The notification worker logs and exits. The sale APIs and
event consumers are still planned.

[Evaluation brief](docs/brief.md) · [Feature flows](docs/flows/README.md) · [OpenAPI](docs/openapi.yaml) · [Event contracts](docs/events.md)

## Quick start

Run from the repository root with **Go 1.26** and **Make**. Health checks
work without PostgreSQL, Redis or RabbitMQ.

```sh
make run SERVICE=gateway
```

From another terminal:

```sh
curl -fsS http://localhost:8080/healthz  # 200 ok
```

Use `make run SERVICE=<name>` in a separate terminal for each service.
Override the bind address with `HTTP_ADDR`, e.g. `HTTP_ADDR=:9000 make run SERVICE=gateway`.

| Service | Port | Planned responsibility |
| --- | ---: | --- |
| `gateway` | 8080 | Routing, JWT/JWKS and rate limits |
| `inventory` | 8081 | Authoritative stock per store and product, flash sale waiting room, reservations, expiry, confirmation and release |
| `checkout` | 8082 | Idempotent orders, mock payments, signed webhooks and compensation |
| `catalog` | 8083 | Product listings and a cached inventory read model |
| `notification` | — | Persist notification jobs, suppress obsolete messages and deliver through a mock provider |

## Planned architecture

```mermaid
flowchart LR
    Client --> Gateway
    Gateway --> Catalog
    Gateway --> Inventory
    Gateway --> Checkout
    Checkout -->|HTTP| Inventory
    Gateway -->|Sessions and rate limits| Redis
    Inventory -->|Discovery and waiting room| Redis
    Catalog -->|Cache| Redis
    Inventory -->|Transactional outbox| RabbitMQ
    Catalog -->|Transactional outbox| RabbitMQ
    Checkout -->|Transactional outbox| RabbitMQ
    RabbitMQ -->|Stock events| Catalog
    RabbitMQ -->|Product events| Inventory
    RabbitMQ -->|Reservation events| Checkout
    RabbitMQ -->|Notification queue| Notification
```

- **Stock:** Inventory checks and reserves available units in one PostgreSQL
  transaction. It records the event in the same transaction so RabbitMQ can
  catch up after an outage.
- **Checkout:** A payment saga confirms or releases the reservation. Retries
  and duplicate callbacks must not double-charge or double-confirm an order.
- **Messaging:** [Flow 06](docs/flows/06-rabbitmq-outbox-and-notifications.md)
  defines ordered outbox publication, projection recovery, dead-letter replay
  and notification delivery. [Event schema](docs/events.schema.json).
- **Spike protection:** [Flow 07](docs/flows/07-gateway-and-resilience.md)
  defines route limits, per-store-product waiting rooms, bounded concurrency,
  dedicated pools, circuit breakers and Redis failure behaviour.
- **Verification:** Use k6 to measure throughput, p95 latency, error rate and
  oversell count. Correlate logs, metrics and traces in SigNoz via OpenTelemetry.

## Local infrastructure

Docker Compose runs the dependencies only. To customize local credentials,
copy [`.env.example`](.env.example) to `.env` before first startup.

```sh
make up             # PostgreSQL :5432, Redis :6379, RabbitMQ :5672
docker compose ps   # inspect container status
make down           # stop the stack; keep named volumes
```

The [RabbitMQ management UI](http://localhost:15672) uses
`RABBITMQ_DEFAULT_USER` and `RABBITMQ_DEFAULT_PASS` from [Compose](compose.yaml).

## PostgreSQL and sqlc

Inventory, checkout and catalog share one database. Each owns a schema,
Goose migration history and generated Go package using native `pgx/v5`.

Once PostgreSQL is ready, run the following with the **Goose v3 CLI**.
Adjust the URL if you changed the Compose defaults.

```sh
export DATABASE_URL='postgres://blinkut:blinkut_dev@localhost:5432/blinkut?sslmode=disable'
for service in inventory checkout catalog; do
  goose -dir "services/$service/db/migrations" -table "${service}_versions" \
    postgres "$DATABASE_URL" up
done
```

Edit `services/<service>/db/queries.sql` and the service's migrations, then
run `make generate` with **sqlc** (tested with v1.31.1). The root
[`sqlc.yaml`](sqlc.yaml) writes each package to its own `db/generated/`.

## Build and test

```sh
make build    # compile all five binaries into bin/
make test     # run go test ./...
```

The shared [Dockerfile](Dockerfile) builds one service per image:

```sh
docker build --build-arg SERVICE=inventory -t blinkut-inventory .
docker run --rm -p 8081:8081 blinkut-inventory
```
