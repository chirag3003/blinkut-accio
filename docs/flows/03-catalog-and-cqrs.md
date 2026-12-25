# Flow 03 — Product catalog, CQRS and caching

[All flows](README.md) · [Store discovery](02-location-and-store-discovery.md) · **Design finalized** · Implementation pending

**Inventory reserves stock immediately. Catalog updates what customers see
asynchronously.** Browsing never calls Inventory, and a reservation never waits
for Catalog's projector, Redis cache updates or a RabbitMQ acknowledgement.

## 3.1 Read and write ownership

CQRS separates the model that accepts a change from the model used to answer
queries. A projection is a local copy of the fields a consumer needs.

```mermaid
flowchart LR
    Browse[Browse] --> Catalog
    Catalog --> Cache[Redis]
    Catalog --> CDB[(Catalog PostgreSQL)]
    Reserve[Reserve] --> Inventory
    Inventory --> IDB[(Inventory PostgreSQL)]
    IDB -->|Stock outbox| S[inventory.stream]
    S --> CP[Catalog projector]
    CP -->|Availability| CDB
    CP -->|After commit| Cache
    CDB -->|Product outbox| P[Product stream]
    P --> IP[Inventory projector]
    IP -->|Product and price| IDB
```

| Authoritative data | Owner | Consumer's read model |
| --- | --- | --- |
| Products, prices and sale flags | Catalog | `inventory.product_projection` |
| Available, held and sold quantities, reservations | Inventory | `catalog.inventory_projection` contains availability only |
| Stores and service areas | Catalog | [Shared Redis geographical index](02-location-and-store-discovery.md#25-shared-redis-read-model) |

Each producer commits its domain change and outbox record together. The relay
publishes after commit, preserving order per aggregate. Applying a projection
never republishes the source event.

## 3.2–3.5 Products, pricing and storage

- One independently purchasable SKU per product. A 500 ml pack and a 1 L pack
  have distinct IDs. Categories are flat.
- Prices are global across stores, in integer paise. `6000` means ₹60.
- `is_flash_sale` selects stricter admission rules and the waiting room.
  Inventory releases stock through seeding or restocking. No campaign tables,
  scheduled discounts or price changes triggered by this flag.
- Store and product IDs are opaque `TEXT` everywhere, including Redis keys,
  API fields, projections and events. Internal event and reservation IDs use UUIDs.

| Table | Key | Other fields |
| --- | --- | --- |
| `catalog.categories` | `id UUID` | `name`, `image_url`, `is_active`, `created_at`, `updated_at` |
| `catalog.products` | `id TEXT` | `category_id UUID`, `name`, `description`, `brand`, `quantity NUMERIC`, `unit`, `mrp BIGINT`, `selling_price BIGINT`, `price_version BIGINT`, `image_url`, `is_flash_sale`, `is_active`, `is_evaluation`, `created_at`, `updated_at` |
| `catalog.inventory_projection` | `(store_id, product_id)` | `available_qty BIGINT`, `version BIGINT`, `updated_at` |
| `inventory.product_projection` | `product_id` | `name`, `brand`, `image_url`, `quantity NUMERIC`, `unit`, `selling_price BIGINT`, `is_active`, `is_flash_sale`, `version BIGINT`, `updated_at` |

Use `TIMESTAMPTZ` timestamps. Product `quantity` describes pack size, not
stock. Require a positive pack size and `0 <= selling_price <= mrp`. Only
the owning service writes each schema. No cross-service foreign keys.

## 3.6 Event contracts and version checks

Use **absolute state** so a newer event can replace an older projection.
The examples show the fields relevant to each projection. Carry the event ID,
schema version, occurrence time and correlation ID across the outbox and broker.

**Inventory → Catalog** — order and version by `(store_id, product_id)`.

```json
{
  "event_type": "StockReserved",
  "store_id": "s1",
  "product_id": "milk",
  "available_qty": 95,
  "version": 12
}
```

`StockInitialized`, `StockReserved`, `ReservationReleased`, `ReservationExpired`,
`StockConfirmed` and `StockReplenished` carry the resulting availability.
Confirmation does not deduct the held quantity again. A store migration emits
the resulting state for each affected store.

**Catalog → Inventory** — order and version by `product_id`.

```json
{
  "event_type": "ProductUpdated",
  "product_id": "milk",
  "name": "Amul Taaza Milk",
  "brand": "Amul",
  "image_url": "/images/milk.webp",
  "quantity": 500,
  "unit": "ml",
  "selling_price": 3000,
  "is_active": true,
  "is_flash_sale": true,
  "version": 4
}
```

Catalog exposes this product revision as `price_version`. Increment it when
the replicated product state changes. It is independent of the stock version.
Both projectors insert missing rows and update only on a strictly newer version.
Inventory joins this local product snapshot to live reservations for the
[cart response](04-inventory-and-reservations.md#cart-response).
The reservation supplies the locked price and number of packs.

```sql
INSERT INTO catalog.inventory_projection AS p
    (store_id, product_id, available_qty, version, updated_at)
VALUES ($1, $2, $3, $4, now())
ON CONFLICT (store_id, product_id) DO UPDATE
SET available_qty = EXCLUDED.available_qty,
    version = EXCLUDED.version,
    updated_at = EXCLUDED.updated_at
WHERE p.version < EXCLUDED.version;
```

### Reservation price

Customer clients send the observed `price_version` to `POST /api/cart/reserve`.
The explicit evaluator request remains valid without it. Never accept a price
amount from the client.

| Observed version vs. Inventory's projection | Action before deducting stock |
| --- | --- |
| Equal | Reserve at the projected price |
| Older | `409 PRICE_CHANGED`; refresh product details |
| Newer | `503 PRICE_SYNC_PENDING` with `Retry-After` |
| Omitted | Use Inventory's current projected price |

Missing product pricing is a synchronization failure, not a zero price.
Reject inactive products. Matching versions can both lag Catalog; that window
is accepted. Snapshot `unit_price` and `price_version` in the reservation
transaction. Preserve both through store migration and checkout until expiry.

## 3.7–3.10 Redis caching

Cache reusable data, not complete responses for arbitrary locations and filters.
All durations are configurable.

| Redis hash | Field → value | Soft TTL | Hard TTL |
| --- | --- | --- | --- |
| `catalog:products` | Product ID → metadata JSON including price revision | 5 min | 6 min |
| `catalog:categories` | Category ID → category JSON | 30 min | 35 min |
| `catalog:stock:<store_id>` | Product ID → `{"available_qty":95,"version":12}` | None | 8–10 s per field |

**Metadata:** invalidate affected entries after Catalog commits a change.
Before soft expiry, serve the cached value. Between soft and hard expiry, serve
it and refresh in the background. After hard expiry, refill from Catalog
PostgreSQL. A partially populated hash is not a complete product listing.

**Stock:** pipeline `HMGET` across eligible stores. Batch-fetch missing fields
from the PostgreSQL projection. A missing field is not zero stock. Collapse
concurrent refills and metadata refreshes per logical key with Go `singleflight`
inside each replica.

Use the same short Redis Lua script for projector updates and cache refills:

1. Read the current field and compare stock versions.
2. If absent or older, `HSET` the committed projection and apply `HEXPIRE`
   to that field with 8–10 seconds of jittered lifetime.
3. Ignore equal or older writes without renewing expiry. Never repopulate an
   expired field from an event rejected by the PostgreSQL version check.

The TTL repairs missed **cache** writes. It cannot fix a lagging projection.

## 3.11–3.13 Checkpoints, batching and failover

Every Catalog replica serves HTTP. One projector owns `inventory.stream` at
a time. Use the same pattern for Inventory's product projector with a distinct
lock key and its own checkpoint table.

| State | Contract |
| --- | --- |
| Leadership | `pg_try_advisory_lock` on a dedicated pgx session per active projector |
| Checkpoint | `consumer_checkpoints(consumer_name, stream_name, last_processed_offset BIGINT, updated_at)`; primary key `(consumer_name, stream_name)` |
| Subscription | RabbitMQ Stream via AMQP 0-9-1, manual ACK, prefetch 500 |
| Start | `x-stream-offset=first` for an initial load; otherwise request `last_processed_offset + 1` |
| Flush | 100 events, 50 ms from the first buffered event, or graceful shutdown, whichever comes first |

Process one batch at a time. Do not restart the timer when new events arrive.
The 50 ms bound is for buffering, not end-to-end delivery.

```mermaid
sequenceDiagram
    participant S as RabbitMQ Stream
    participant P as Active projector
    participant DB as Catalog PostgreSQL
    participant R as Redis
    S->>P: Ordered deliveries with stream offsets
    P->>P: Validate and coalesce valid stock snapshots
    P->>DB: Commit projection rows, dead letters and checkpoint together
    alt Commit succeeded
        P->>R: Best-effort pipeline of versioned writes
        P->>S: ACK committed deliveries
    else Transient database failure
        P->>P: Pause and retry without advancing the checkpoint
    end
```

- Keep the highest valid version per `(store_id, product_id)` in the batch.
  Only coalesce latest-state projections, never payment or notification effects.
- Use the broker's `x-stream-offset` delivery header, not the AMQP delivery tag,
  event ID or stock version. Offsets may have gaps. Advance through the last
  **fully handled** delivery, including duplicates and durably quarantined events.
- Run projection and checkpoint transactions on the lock-owning connection.
  On session loss, stop consuming. Standbys retry acquisition every 2 s with
  jitter. The winner reloads the checkpoint before subscribing.
- On shutdown, stop intake, flush pending work if possible, then close the
  subscription and release the lock. Never return a locked session to the pool.
- Redis failure after commit does not block the stream. Record the error and
  let field expiry repair the cache. If the worker dies before ACK, the next
  leader still resumes from the committed PostgreSQL checkpoint.

## 3.14 Dead letters and retries

Retry transient failures such as deadlocks and timeouts with exponential
backoff (100 ms initial, ×2, 5 s cap, jitter). Do not skip an uncommitted batch.

Quarantine malformed payloads, missing required fields and unsupported schema
versions in the consumer's PostgreSQL `dead_letter_events` table. Save the raw
bytes even when JSON decoding fails.

| Key | Fields |
| --- | --- |
| `id UUID`, unique `(stream_name, stream_offset)` per projector | `event_id UUID NULL`, `raw_payload BYTEA`, `error_reason`, `retry_count`, `status`, `created_at`, `replayed_at NULL` |

Planned CLI targets: `make dlq-list`, `make dlq-replay EVENT_ID=<dead-letter-id>`
and `make dlq-replay-all`. Select by the dead-letter row ID because the source
event ID may be unreadable. After fixing the cause, rerun validation and the
version-guarded handler. Mark successful repairs as replayed without moving
the live checkpoint backwards. Preserve the original bytes for diagnosis.

## 3.15 Offline projection rebuild

Planned command: `make projection-rebuild SERVICE=catalog`. This rebuilds the
stock projection, not the products, categories or authoritative inventory.

1. Pause the live projector across replicas and acquire its leadership lock.
2. **Before clearing anything**, verify retained history covers the initial
   stock baseline and subsequent changes. The proposed retention is 7 days.
   Abort if coverage cannot be established; `first` means earliest retained.
3. Mark stock availability `UNKNOWN` across replicas. Clear the projection and
   reset its checkpoint together. Keep product metadata readable.
4. Replay from the baseline through a recorded stream boundary using normal
   version checks. Keep incomplete state out of customer responses.
5. Invalidate Catalog stock cache entries, resume live consumption at the next
   offset and restore availability once caught up and healthy. If interrupted,
   keep the rebuild flag set until recovery completes.

## 3.16 Freshness and graceful degradation

**An idle SKU is not a stale SKU.** Inventory emits a heartbeat every 5 s
through the same outbox and stream. Share projector progress across HTTP
replicas. Track heartbeat source time, broker connectivity, consumer lag,
oldest unpublished event age and failures. Replaying an old heartbeat must
not make the pipeline appear current.

| Condition | Customer-visible behaviour |
| --- | --- |
| No stock mutations, healthy heartbeat and no backlog | Keep normal availability regardless of row age |
| Pipeline unhealthy for over 10 s (configurable) | Mark affected availability `UNKNOWN`, omit quantity and allow reservation attempts |
| Inventory slow or down | Browse independently; reservation success still requires Inventory |
| Redis unavailable | GoBreaker opens. Bound concurrent store-specific reads against Catalog PostgreSQL; geographical discovery returns `503` |
| Catalog PostgreSQL unavailable | Serve usable cached data within hard TTLs; pause projection writes. Return `503` if required data cannot be read |

Measure commit-to-projection and commit-to-cache lag in SigNoz. Target p95
under 500 ms during normal operation. Track batch size, active projector,
consumer retries, cache failures, pending dead letters and replay outcomes.

## 3.17–3.19 Public catalog API

| GET endpoint | Result |
| --- | --- |
| `/api/categories` | Active categories |
| `/api/products?lat=12.9716&lng=77.5946` | Products across serviceable stores |
| `/api/products/:id` | Product details; coordinates provide location-specific availability |
| `/api/stores/:storeId/products` | Products for that store only. Without pagination parameters return the complete listing |

Both listing endpoints accept the following optional query parameters.

| Parameters | Semantics |
| --- | --- |
| `search`, `category_id` | Case-insensitive substring of name or brand; exact category ID |
| `min_price`, `max_price` | Inclusive selling-price bounds in paise |
| `flash_sale`, `in_stock` | Boolean filters; `in_stock=true` includes only `IN_STOCK` and `LOW_STOCK` |
| `sort` | `name_asc` (default), `name_desc`, `price_asc`, `price_desc`, `discount_desc` (percentage) |
| `page`, `limit` | Offset pagination, page 1, default 20, maximum 100 |

Filter in Go: select active products → apply metadata filters → resolve stores
and availability in bulk → apply stock filters → sort with product ID as the
tie-breaker → compute totals → slice the page. Reject invalid ranges, sort
values or pagination with `400`. Treat zero MRP as zero discount.

Example: `GET /api/products?lat=12.9716&lng=77.5946&search=milk&limit=10`

```json
{
  "serviceable": true,
  "products": [{
    "id": "milk",
    "name": "Amul Taaza Milk",
    "brand": "Amul",
    "quantity": 500,
    "unit": "ml",
    "mrp": 3500,
    "selling_price": 3000,
    "price_version": 4,
    "category_id": "21a3ad27-c4b9-41f2-8064-e4951013b79a",
    "image_url": "/images/milk.webp",
    "is_flash_sale": true,
    "availability": "LOW_STOCK",
    "remaining_qty": 3,
    "store_id": "s1"
  }],
  "pagination": {"page":1,"limit":10,"total":1,"total_pages":1,"has_next":false,"has_previous":false}
}
```

Use [Flow 02's store selection and low-stock threshold](02-location-and-store-discovery.md#23-browse-products).
The product's `id` becomes `product_id` in the reservation request.

## 3.20 Evaluation setup

Keep the [Flow 01 setup contract](01-authentication.md#18-evaluation-setup)
unchanged. In evaluation mode, the Gateway orchestrates authenticated internal
calls. **A successful setup response must allow an immediate reservation**,
even if asynchronous product propagation is delayed.

1. Catalog finds or creates the exact supplied store and product IDs. Preserve
   existing metadata. Mark newly created fixtures as evaluation data. A missing
   product defaults to `Evaluation Product`, active, MRP and selling price
   both `10000` paise. Keep synthetic stores out of normal GEO discovery.
2. Catalog returns the authoritative product snapshot and revision. Inventory
   synchronously initializes its product projection with the same version guard,
   sets stock to the requested quantity and writes its stock outbox record.
   Repeated setup must not add stock or reset versions backwards.
3. After both services commit, the Gateway persists evaluation users and sessions
   and issues access tokens. On failure, stop without reporting success.
   Subsequent asynchronous duplicates are harmless.

## Acceptance checks

| Scenario | Expected result |
| --- | --- |
| Stock versions `10, 12, 11, 12` arrive | PostgreSQL and Redis converge to version 12 |
| Client and Inventory price versions differ | Correct `409` or `503`, no stock mutation; an existing hold keeps its original price |
| 100 events for one SKU, then one isolated event | One coalesced row per batch; the isolated event flushes on the timer |
| Leader killed before or after batch commit | Standby resumes without missing an earlier delivery or regressing the checkpoint |
| One malformed delivery in a valid batch | Dead letter, valid rows and progress commit together; replay cannot overwrite newer state |
| Redis fails after a projection commit | Consumption continues; expired cache entries refill from the current projection |
| Healthy idle stream vs. broken heartbeat | Old but valid stock stays visible; prolonged pipeline failure yields `UNKNOWN` |
| Full replay vs. insufficient retention | Rebuilt rows match the source state; insufficient history aborts before truncation |
| Filtered results span multiple pages | Availability filtering precedes totals and slicing; equal sort values have stable order |
| New non-UUID evaluator IDs; product consumer paused | Setup returns usable tokens; immediate explicit reservation succeeds while stock remains |
