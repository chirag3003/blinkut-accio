# Blinkut — Flash Sale Backend

At 8 PM, Blinkut releases **50,000 units across 20 products and 500 dark stores**.
The previous sale oversold 9% of stock, checkout failed at 3,000 requests per
second, and customers saw availability that was minutes out of date.

The goal is **zero oversell**, even when every buyer competes for the same
product at one store. Checkout must tolerate retries and delayed payments.
Catalog reads should reflect stock changes within seconds and stay available
when inventory slows down.

**Current status:** Partially implemented. Core auth (#3, #17, #18),
explicit-store reservations, cart edits and expiry (#4, #7, #14), and checkout,
signed webhooks and order confirmation (#5, #6) are merged. All four HTTP
services expose `GET /healthz`; Gateway also exposes `GET /healthz/catalog`.
Catalog has only internal eval setup; Notification logs `ready` and waits for
shutdown. Event relays, store discovery, catalog browsing, refunds, rate limits,
waiting rooms and circuit breakers are still open.

[Evaluation brief](docs/brief.md) · [Feature flows](docs/flows/README.md) · [OpenAPI](docs/openapi.yaml) · [Event contracts](docs/events.md)

## Quick start

From the repository root with **Go 1.26**, **Make**, **Bash** and a local
**Docker** daemon on Linux, run:

```sh
make e2e
```

This builds and runs the five binaries, migrates a fresh PostgreSQL database
and proves that a request through the Gateway reaches Catalog. Each run has
its own containers, random loopback ports and cleanup. No `.env` is needed.

For an interactive stack, use Docker Compose v2. Load the environment in
each service terminal. Adjust the URLs if you change the local credentials.

```sh
cp -n .env.example .env
openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out jwt-signing.pem
set -a
. ./.env
set +a
make up
make migrate
make build
bin/catalog
```

In separate terminals with the same environment run `bin/gateway`,
`bin/inventory`, `bin/checkout` and `bin/notification`. Alternatively use
`make run SERVICE=<name>`. Stop services with Ctrl+C before `make down`.

```sh
curl -i -H 'X-Correlation-ID: demo-1' http://localhost:8080/healthz/catalog
```

Expect `200 ok`, the same ID in the response headers and `correlation_id`
in both services' JSON logs. `GET /healthz` checks only the receiving process.
Set `OTEL_EXPORTER_OTLP_ENDPOINT` to an OTLP/HTTP collector base URL to
export metrics and traces. Leave it unset to run locally without a collector.

| Service | Port | Responsibility |
| --- | ---: | --- |
| `gateway` | 8080 | Implemented: routing, OTP sign-in, JWT/JWKS, sessions, revocation, eval setup, webhook guard. Planned: rate limits |
| `inventory` | 8081 | Implemented: explicit-store reserve, cart reads/edits/cancel, expiry sweeper, checkout bind/confirm. Planned: nearest-store allocation, waiting room, outbox relay |
| `checkout` | 8082 | Implemented: idempotent checkout, order reads, mock payment provider, signed webhook inbox, confirmation worker. Planned: retries, timeouts, refunds, expiry close, outbox relay |
| `catalog` | 8083 | Implemented: internal eval setup. Planned: product listings, search, cached inventory read model, event projector |
| `notification` | — | Placeholder: logs `ready` and waits for shutdown. Planned: persist and deliver customer notifications |

## Target architecture

Some arrows below (RabbitMQ relays/consumers, Catalog cache/browse, waiting
room and rate limits) are still open tickets.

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

Run `make migrate` with `DATABASE_URL` exported. Gateway (`auth`), Inventory,
Checkout, Catalog and Notification each have a schema, Goose history and
generated Go package using native `pgx/v5`. Re-running applies pending changes.

Add numbered Goose SQL files in `services/<service>/db/migrations/`, edit
`services/<service>/db/queries.sql` (`db/queries/` for Inventory), then run `make generate`. Commit the
`db/generated/` changes. Goose and sqlc are pinned in `go.mod`.

### Configuration

All services require `DATABASE_URL`. Gateway, Inventory and Catalog require
`REDIS_URL`; every service except Gateway requires `RABBITMQ_URL`. Gateway also
requires a shared RSA signing key (`JWT_SIGNING_KEY_FILE` or `JWT_SIGNING_KEY_PEM`;
generate a Git-ignored local key with `openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out jwt-signing.pem`
and never commit it) and `OTP_HMAC_SECRET` (at least 32 bytes; set `MOCK_OTP_ENABLED=true`
to allow demo OTPs locally). Checkout requires `PAYMENT_WEBHOOK_SECRET` (also
used by its embedded mock webhook dispatcher targeting `GATEWAY_URL`, default
`http://127.0.0.1:8080`).

Override `HTTP_ADDR` per process. Service URLs default to loopback:
`CATALOG_URL=http://127.0.0.1:8083` (Gateway),
`INVENTORY_URL=http://127.0.0.1:8081` (Gateway, Checkout),
`CHECKOUT_URL=http://127.0.0.1:8082` (Gateway), and
`JWKS_URL=http://127.0.0.1:8080/.well-known/jwks.json` (Inventory, Checkout,
Catalog). Gateway also reads `ALLOWED_ORIGIN` (default `http://localhost:3000`)
and `EVAL_ENABLED` (default `false`). Internal routes use
`INTERNAL_SECRET_<SERVICE>`. Timeouts take Go durations:
`CONNECT_TIMEOUT=5s`, `HTTP_READ_TIMEOUT=5s`, `PROXY_TIMEOUT=3s`,
`SHUTDOWN_TIMEOUT=10s`. Defaults: `REDIS_POOL_SIZE=10`, `PROXY_MAX_CONNS=512`.

Override pools per process using `PG_<WORKLOAD>_MAX`, e.g. `PG_CUSTOMER_MAX=35`.
Defaults per replica: Gateway auth 10; Inventory customer/critical/background
35/10/5; Checkout customer/payments/background 20/10/5; Catalog customer/background
15/5; Notification ingestion/delivery 5/5. Two replicas each use up to 250
connections. Compose defaults to `PG_MAX_CONNECTIONS=300`, leaving room for
12 dedicated relay and projector connections and 38 operational connections.

Each replica also bounds its in-flight requests per operation group (Flow 07
§7.6) and answers the excess `429 SERVICE_OVERLOADED`. Override a group with
`<GROUP>_CONCURRENCY`, `<GROUP>_QUEUE_SIZE` and `<GROUP>_QUEUE_TIMEOUT`, for
`RESERVATION` (100, 200, 200ms), `CHECKOUT` (50, 100, 200ms), `CATALOG`
(500, 500, 100ms), `ORDERS` (200, 200, 100ms) and `WEBHOOK` (100, 100, 200ms).

Inventory admits new flash-product reservations at a rate shared by its replicas
(Flow 07 §7.3), per store and product: `WAITING_ROOM_ADMISSIONS=200` per
`WAITING_ROOM_INTERVAL=1s`. A place unused for `WAITING_ROOM_INACTIVITY=10s` is
dropped; idle queues go after `WAITING_ROOM_IDLE_TTL=60s`, which must be longer.
`WAITING_ROOM_TIMEOUT=1s` bounds each check.

## Operator commands

Seeding, restocking and product updates are commands, not public endpoints.
Each runs from the repository root with `DATABASE_URL` exported, writes
through the owning service's own data access and outbox records in the same
transaction, and leaves publishing and projection to the running services.

```sh
make seed                    # the whole sale: 500 stores, 10 localities, 5 categories,
                             # 20 products (10 flash) and 50,000 units, in batches
make restock ARGS='-store store-001 -product product-01 -qty 50'
make update-product ARGS='-product product-01 -price 2800'
```

- `seed` creates the stores, localities, categories, products and opening
  stock of the flash sale, with their `ProductUpdated` and `StockInitialized`
  records. Re-running it creates only what is missing: it adds no stock and
  moves no version backwards. `-stores`, `-products`, `-units` and `-radius`
  change the scale from the brief's, and every store radius must fit the
  maximum supported delivery radius of 10 km. `SEED_BATCH_SIZE` sets the
  stock batch size (default 500).
- `restock` adds units to one existing stock row, raising its total stock and
  publishing `StockReplenished` at the row's next version.
- `update-product` changes only the fields given (`-name`, `-brand`, `-image`,
  `-description`, `-pack-size`, `-unit`, `-price`, `-mrp`, `-flash`,
  `-active`) and commits the new revision and its `ProductUpdated` record
  together. The revision increases only when a replicated field changes.
  Invalid prices and pack sizes are rejected and change nothing.

### Dead letters

Export `DATABASE_URL` and run `make migrate` before operating on dead letters.
Use the row `id` printed by `dlq-list`:

```sh
make dlq-list SERVICE=catalog SOURCE=consumer
make dlq-inspect SERVICE=catalog SOURCE=consumer ID=318da21a-b387-442d-bb94-6997666a4664
make dlq-replay SERVICE=catalog SOURCE=consumer ID=318da21a-b387-442d-bb94-6997666a4664
make dlq-replay-all SERVICE=catalog SOURCE=consumer
```

| `SERVICE` | `SOURCE` |
| --- | --- |
| `catalog`, `inventory` | `outbox`, `consumer` |
| `checkout` | `outbox`, `consumer`, `webhook_dispatch`, `webhook_inbox` |
| `notification` | `consumer`, `delivery` |

List prints one JSON object per failed row. Inspect prints the full row,
including `replay_history` and, for byte payloads, the original bytes in
PostgreSQL's `\x` hex format. It also works after replay, while the row is retained.
Inbox IDs are provider event IDs; dispatch IDs identify individual deliveries.

Replay applies consumer effects locally with the original bytes and leaves the
live checkpoint alone. Catalog queues a stock cache refresh with the repair;
its worker applies the refresh when Redis is available. Still-invalid consumer
records stay quarantined and make the command exit nonzero. Replay-all
continues past failed attempts and visits a row at most once per run. It
pages by `DLQ_BATCH_SIZE` (default 100);
`DLQ_DB_TIMEOUT` bounds each database operation (default `5s`).

Outbox, webhook and notification jobs return to their normal worker queues;
`rescheduled` is an acknowledgement that the row is ready, not that it was
published, processed or delivered. Missing, already processed or currently
claimed rows are skipped. Superseded notification jobs remain ineligible.
Replay logs the attempts, outcomes and remaining dead-letter count on stderr.

### Projection rebuild and recovery

Two commands replace a damaged read model as a whole:

```sh
make projection-rebuild SERVICE=catalog     # stock, by replaying inventory.stream from its first event
make projection-recover SERVICE=catalog     # stock, from a snapshot of Inventory's current stock
make projection-recover SERVICE=inventory   # products, from a snapshot of Catalog's current products
```

Export `DATABASE_URL` and `RABBITMQ_URL`, and run `make migrate` first. Recovery
also calls the other service: Catalog's needs `INVENTORY_URL` and
`INTERNAL_SECRET_CATALOG`, Inventory's `CATALOG_URL` and
`INTERNAL_SECRET_INVENTORY`. The services keep running throughout.

- **Which one:** use rebuild while the stream still holds its first event. It
  refuses, and names recover instead, if history is missing. Recover always
  works as long as the other service answers.
- **When:** a projector that finds that its stream lost events it had not read
  logs `stream history lost` at error level, counts it in
  `<name>.projector.history_lost`, sets `<name>.projector.paused` and stops on
  every replica. It resumes only after a recovery.
- **Meanwhile:** the projector is paused and all of Catalog's stock is `UNKNOWN`,
  without a quantity. Products, prices and reservations stay available, and the
  old rows stay in place until the new ones replace them in one transaction.
  Inventory goes on reserving at the prices it already has.
- **Afterwards:** stock is shown again once a new heartbeat proves that Catalog
  caught up, normally within 5 seconds. Dead letters that the new rows make
  obsolete become `RESOLVED`.
- **If it fails or is killed:** the projection stays marked unhealthy and its
  projector paused. Run either command again; it starts from nothing. Only one
  can run per projection.

A recovery restores current state only. It does not repeat reservation
endings, refunds or notifications that a consumer missed; reconcile those
against the owning service's records.

Settings, with `CATALOG` or `INVENTORY_PRODUCT` as the prefix:
`<PREFIX>_PROJECTOR_HISTORY_TIMEOUT=5s` (silence after which a stream is taken to
have ended), `_PAUSE_TIMEOUT=1m` (wait for the live projector),
`_SWAP_TIMEOUT=1m` and `_REBUILD_ATTEMPTS=3`. The service that provides the
snapshot reads `SNAPSHOT_LIFETIME=5m`, `SNAPSHOT_PAGE_SIZE=1000` and
`SNAPSHOT_TIMEOUT=10s`; the command reads `SNAPSHOT_FETCH_TIMEOUT=15s` per page.

## Build and test

```sh
make build    # compile all five binaries into bin/
make test     # all tests including Docker end-to-end tests
make e2e      # just the end-to-end suite
go vet ./...
```

The shared [Dockerfile](Dockerfile) builds one service per image:

```sh
docker build --build-arg SERVICE=inventory -t blinkut-inventory .
docker run --rm --network host --env-file .env blinkut-inventory  # Linux
```
