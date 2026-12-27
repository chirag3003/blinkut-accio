# Settings

[Project overview](../README.md) · [Deployment settings](../deploy/.env.example)

Every environment variable the services read, with its default.

## Required variables

Every required variable is listed in [`.env.example`](../.env.example) with a safe
local placeholder. Any credential below may be supplied directly as `<NAME>` or
from a file as `<NAME>_FILE` (for example, pointing into `/run/secrets/` in
Docker Swarm, readable by the container's non-root user `65532:65532`). Trailing
newlines in secret files are stripped. Setting both forms, or supplying a
missing, empty, or unreadable file, stops startup naming the setting without
printing its value or contents.

| Variable | Required by | Notes |
| --- | --- | --- |
| `DATABASE_URL` / `DATABASE_URL_FILE` | All services and operator commands | PostgreSQL connection URL |
| `REDIS_URL` / `REDIS_URL_FILE` | `gateway`, `inventory`, `catalog` | Redis connection URL |
| `RABBITMQ_URL` / `RABBITMQ_URL_FILE` | `inventory`, `checkout`, `catalog`, `notification`, `projection` | RabbitMQ AMQP URL |
| `JWT_SIGNING_KEY_FILE` or `JWT_SIGNING_KEY_PEM` (or `JWT_SIGNING_KEY_PEM_FILE`) | `gateway` | Shared RS256 private key; set only one form. Extra rotation public keys use `JWT_EXTRA_PUBLIC_KEYS` (`kid=path,...`). |
| `OTP_HMAC_SECRET` / `OTP_HMAC_SECRET_FILE` | `gateway` | At least 32 bytes |
| `PAYMENT_WEBHOOK_SECRET` / `PAYMENT_WEBHOOK_SECRET_FILE` | `checkout` | Shared HMAC secret for webhooks |

Internal routes check `INTERNAL_SECRET_GATEWAY`, `INTERNAL_SECRET_INVENTORY`,
`INTERNAL_SECRET_CHECKOUT`, and `INTERNAL_SECRET_CATALOG` (or their `*_FILE`
equivalents, including during `projection recover`). Set the same values in
every service (included in `.env.example`). A service refuses to start when one
it needs is unset, and answers internal calls with a wrong one with `401`.

## Shared optional settings

| Variable | Default | Notes |
| --- | --- | --- |
| `HTTP_ADDR` | `:8080` for `gateway`, `127.0.0.1:8081`–`8083` for `inventory`, `checkout`, `catalog` | Listen address. Only the Gateway may be public. |
| `CONNECT_TIMEOUT` | `5s` | Dependency connect timeout |
| `HTTP_READ_TIMEOUT` | `5s` | HTTP server read timeout |
| `PROXY_TIMEOUT` | `3s` | Upstream proxy timeout |
| `SHUTDOWN_TIMEOUT` | `10s` | Graceful shutdown timeout |
| `READINESS_TIMEOUT` | `2s` | Longest `GET /readyz` waits for its checks |
| `ENVIRONMENT` | `local` (`production` in the deployment) | Named in every log line, trace and metric |
| `REDIS_POOL_SIZE` | `10` | `gateway`, `inventory`, `catalog` |
| `RABBITMQ_RECONNECT_MAX` | `5s` | `inventory`, `checkout`, `catalog`, `notification` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | unset | OTLP/HTTP collector base URL |
| `PG_MAX_CONNECTIONS` | `300` | Docker Compose PostgreSQL limit |
| `GEO_MAX_RADIUS_M` | `10000` | Max delivery radius in meters |
| `WEBHOOK_MAX_BYTES` | `16384` | Max webhook body size (bytes) |
| `WEBHOOK_SIGNATURE_WINDOW` | `5m` | Accepted webhook signature age |
| `DLQ_BATCH_SIZE` | `100` | Rows per `dlq-replay-all` batch |
| `DLQ_DB_TIMEOUT` | `5s` | Per-operation DLQ DB timeout |
| `SEED_BATCH_SIZE` | `500` | Stock batch size for `make seed` |
| `SNAPSHOT_LIFETIME` | `5m` | Snapshot validity window |
| `SNAPSHOT_PAGE_SIZE` | `1000` | Rows per snapshot page |
| `SNAPSHOT_TIMEOUT` | `10s` | Server snapshot query timeout |
| `SNAPSHOT_FETCH_TIMEOUT` | `15s` | Client timeout per snapshot page |

Per-workload PostgreSQL pool caps use `PG_<WORKLOAD>_MAX`. Defaults per replica:
`gateway` (`auth` 10), `inventory` (`customer` 35, `critical` 10, `background`
5), `checkout` (`customer` 20, `payments` 10, `background` 5), `catalog`
(`customer` 15, `background` 5), and `notification` (`ingestion` 5, `delivery`
5).

Concurrency limiters use `<GROUP>_CONCURRENCY`, `<GROUP>_QUEUE_SIZE`, and
`<GROUP>_QUEUE_TIMEOUT`: `RESERVATION` (`100`, `200`, `200ms`),
`CART_READ` (`200`, `200`, `100ms`), `CART_EDIT` (`100`, `100`, `200ms`), `CHECKOUT`
(`50`, `100`, `200ms`), `CATALOG` (`500`, `500`, `100ms`), `ORDERS` (`200`,
`200`, `100ms`), and `WEBHOOK` (`100`, `100`, `200ms`).

Circuit breakers use `BREAKER_CONSECUTIVE_FAILURES` (`10`),
`BREAKER_MIN_OUTCOMES` (`20`), `BREAKER_FAILURE_PERCENT` (`50`),
`BREAKER_PROBES` (`3`), `BREAKER_WINDOW` (`10s`), `BREAKER_BUCKET` (`1s`), and
`BREAKER_OPEN_TIMEOUT` (`5s`).

Outbox relays use `OUTBOX_BATCH_SIZE` (`100`), `OUTBOX_MAX_ATTEMPTS` (`10`),
`OUTBOX_CLEANUP_BATCH` (`1000`), `OUTBOX_LEASE` (`10s`),
`OUTBOX_CONFIRM_TIMEOUT` (`5s`), `OUTBOX_LEADER_RETRY` (`1s`), `OUTBOX_POLL_MIN`
(`50ms`), `OUTBOX_POLL_MAX` (`200ms`), `OUTBOX_RETRY_MIN` (`100ms`),
`OUTBOX_RETRY_MAX` (`30s`), `OUTBOX_CLEANUP_INTERVAL` (`5m`), and
`OUTBOX_RETENTION` (`24h`).

Projectors use `<PREFIX>_PROJECTOR_*` with prefix `CATALOG`, `INVENTORY_PRODUCT`,
or `CHECKOUT`: `BATCH_SIZE` (`100`), `PREFETCH` (`500`), `FLUSH_INTERVAL`
(`50ms`), `LEADER_RETRY` (`2s`), `DB_TIMEOUT` (`5s`), `PING_INTERVAL` (`1s`),
`RETRY_MIN` (`100ms`), `RETRY_MAX` (`5s`), `HISTORY_TIMEOUT` (`5s`),
`PAUSE_TIMEOUT` (`1m`), `SWAP_TIMEOUT` (`1m`), and `REBUILD_ATTEMPTS` (`3`).

## Gateway

| Variable | Default |
| --- | --- |
| `CATALOG_URL` | `http://127.0.0.1:8083` |
| `INVENTORY_URL` | `http://127.0.0.1:8081` |
| `CHECKOUT_URL` | `http://127.0.0.1:8082` |
| `PROXY_MAX_CONNS` | `512` |
| `ALLOWED_ORIGIN` | `http://localhost:3000` |
| `TRUSTED_PROXIES` | unset |
| `EVAL_ENABLED` | `false` |
| `EVAL_CLEANUP_INTERVAL` | `1m` |
| `JWT_SIGNING_KEY_ID` | `blinkut-key-01` |
| `JWT_EXTRA_PUBLIC_KEYS` | unset (`kid=path,...`) |
| `JWT_ACCESS_TTL` | `15m` |
| `JWT_CLOCK_SKEW` | `30s` |
| `REFRESH_TOKEN_TTL` | `720h` (`30d`) |
| `OTP_TTL` | `5m` |
| `OTP_RESEND_COOLDOWN` | `30s` |
| `OTP_LIMIT_WINDOW` | `15m` |
| `OTP_MAX_ATTEMPTS` | `3` |
| `OTP_PHONE_LIMIT` | `5` |
| `OTP_IP_LIMIT` | `30` |
| `MOCK_OTP_ENABLED` | `false` |
| `MOCK_OTP_CODE` | `123456` |
| `AUTH_STORE_TIMEOUT` | `2s` |
| `REVOCATION_SYNC_INTERVAL` | `5s` |
| `REVOCATION_RETRY_INTERVAL` | `200ms` |
| `RATE_LIMIT_CART_CHECKOUT_RATE` / `_BURST` | `10` / `20` |
| `RATE_LIMIT_ORDERS_RATE` / `_BURST` | `2` / `5` |
| `RATE_LIMIT_CATALOG_RATE` / `_BURST` | `2000` / `4000` |
| `RATE_LIMIT_CATALOG_FALLBACK_RATE` / `_BURST` | `200` / `400` |
| `RATE_LIMIT_FALLBACK_MAX_ENTRIES` | `10000` |
| `RATE_LIMIT_STORE_TIMEOUT` | `2s` |
| `RATE_LIMIT_FALLBACK_AFTER` | `200ms` |

## Inventory

| Variable | Default |
| --- | --- |
| `JWKS_URL` | `http://127.0.0.1:8080/.well-known/jwks.json` |
| `JWKS_REFRESH_INTERVAL` | `5m` |
| `JWKS_UNKNOWN_KEY_COOLDOWN` | `10s` |
| `CATALOG_URL` | `http://127.0.0.1:8083` |
| `RESERVATION_TTL` | `5m` |
| `PAYMENT_DEADLINE_TTL` | `10m` |
| `IDEMPOTENCY_KEY_TTL` | `24h` |
| `IDEMPOTENCY_CLEANUP_INTERVAL` | `1m` |
| `EXPIRY_SWEEP_INTERVAL` | `1s` |
| `EXPIRY_BATCH_SIZE` | `500` |
| `INVENTORY_HEARTBEAT_INTERVAL` | `5s` |
| `INVENTORY_HEARTBEAT_BLOCKED_AFTER` | `10s` |
| `WAITING_ROOM_ADMISSIONS` | `200` |
| `WAITING_ROOM_INTERVAL` | `1s` |
| `WAITING_ROOM_INACTIVITY` | `10s` |
| `WAITING_ROOM_IDLE_TTL` | `60s` |
| `WAITING_ROOM_TIMEOUT` | `1s` |
| `GEO_NOTIFY_TIMEOUT` | `1s` |

## Checkout

| Variable | Default |
| --- | --- |
| `JWKS_URL` | `http://127.0.0.1:8080/.well-known/jwks.json` |
| `JWKS_REFRESH_INTERVAL` | `5m` |
| `JWKS_UNKNOWN_KEY_COOLDOWN` | `10s` |
| `INVENTORY_URL` | `http://127.0.0.1:8081` |
| `GATEWAY_URL` | `http://127.0.0.1:8080` |
| `SAGA_LEASE_DURATION` | `30s` |
| `SAGA_SCAN_INTERVAL` | `5s` |
| `SAGA_SCAN_BATCH` | `100` |
| `SAGA_SCAN_CONCURRENCY` | `10` |
| `SAGA_STUCK_AFTER` | `2m` |
| `SAGA_STUCK_RETRIES` | `5` |
| `STUCK_CHECK_INTERVAL` | `30s` |
| `PAYMENT_WORKER_INTERVAL` | `200ms` |
| `PAYMENT_WORKER_BATCH` | `25` |
| `PAYMENT_RETRY_BASE` | `1s` |
| `PAYMENT_RETRY_CAP` | `1m` |
| `PAYMENT_RECONCILE_AFTER` | `30s` |
| `PAYMENT_RECONCILE_INTERVAL` | `15s` |
| `PAYMENT_LATE_CAPTURE_WINDOW` | `24h` |
| `RESERVATION_RECONCILE_INTERVAL` | `1m` |
| `WEBHOOK_INBOX_MAX_ATTEMPTS` | `8` |
| `MOCK_PAYMENT_PROFILE` | `mixed` |
| `MOCK_PAYMENT_MIN_DELAY` | `1s` |
| `MOCK_PAYMENT_MAX_DELAY` | `3s` |
| `MOCK_PAYMENT_FAILURE_RATE` | `0.1` |
| `MOCK_REFUND_FAILURES` | `0` |
| `MOCK_DELIVERY_INTERVAL` | `200ms` |
| `MOCK_DELIVERY_LEASE` | `30s` |
| `MOCK_DELIVERY_TIMEOUT` | `3s` |
| `MOCK_DELIVERY_RETRY_BASE` | `1s` |
| `MOCK_DELIVERY_RETRY_CAP` | `1m` |
| `MOCK_DELIVERY_BATCH` | `100` |
| `MOCK_DELIVERY_CONCURRENCY` | `25` |
| `MOCK_DELIVERY_MAX_ATTEMPTS` | `8` |

## Catalog

| Variable | Default |
| --- | --- |
| `INVENTORY_URL` | `http://127.0.0.1:8081` |
| `LOW_STOCK_THRESHOLD` | `5` |
| `CATALOG_DEFAULT_PAGE_SIZE` | `20` |
| `CATALOG_MAX_PAGE_SIZE` | `100` |
| `CATALOG_UNKNOWN_AFTER` | `10s` |
| `CATALOG_HEALTH_REFRESH` | `500ms` |
| `CATALOG_HEALTH_TIMEOUT` | `3s` |
| `CATALOG_CACHE_PRODUCT_SOFT_TTL` | `5m` |
| `CATALOG_CACHE_PRODUCT_HARD_TTL` | `6m` |
| `CATALOG_CACHE_CATEGORY_SOFT_TTL` | `30m` |
| `CATALOG_CACHE_CATEGORY_HARD_TTL` | `35m` |
| `CATALOG_CACHE_STOCK_TTL_MIN` | `8s` |
| `CATALOG_CACHE_STOCK_TTL_MAX` | `10s` |
| `CATALOG_CACHE_TIMEOUT` | `250ms` |
| `CATALOG_CACHE_FILL_TIMEOUT` | `3s` |
| `CATALOG_CACHE_INVALIDATE_INTERVAL` | `100ms` |
| `GEO_REBUILD_LEASE` | `30s` |
| `GEO_REBUILD_TIMEOUT` | `5s` |
| `GEO_REVISION_INTERVAL` | `1s` |
| `GEO_LOOKUP_TIMEOUT` | `1s` |

## Notification

| Variable | Default |
| --- | --- |
| `NOTIFICATION_PREFETCH` | `10` |
| `NOTIFICATION_INGEST_TIMEOUT` | `5s` |
| `NOTIFICATION_INGEST_RETRY_MIN` | `100ms` |
| `NOTIFICATION_INGEST_RETRY_MAX` | `5s` |
| `NOTIFICATION_WORKER_INTERVAL` | `200ms` |
| `NOTIFICATION_WORKER_BATCH` | `25` |
| `NOTIFICATION_WORKER_CONCURRENCY` | `25` |
| `NOTIFICATION_LEASE` | `30s` |
| `NOTIFICATION_DELIVERY_TIMEOUT` | `5s` |
| `NOTIFICATION_SAVE_TIMEOUT` | `5s` |
| `NOTIFICATION_MAX_ATTEMPTS` | `8` |
| `NOTIFICATION_RETRY_BASE` | `1s` |
| `NOTIFICATION_RETRY_CAP` | `1m` |
| `MOCK_NOTIFICATION_MODE` | `normal` |
| `MOCK_NOTIFICATION_MIN_DELAY` | `10ms` |
| `MOCK_NOTIFICATION_MAX_DELAY` | `50ms` |
| `MOCK_NOTIFICATION_FAILURE_RATE` | `0` |
| `MOCK_NOTIFICATION_FAIL_FIRST` | `0` |
