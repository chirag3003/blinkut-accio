# Flow 02 — Location and store discovery

[All flows](README.md) · [Authentication](01-authentication.md) · **Design finalized** · Implementation pending

**Catalog suggests a store. Inventory allocates stock.** Different products can
come from different stores, but a single reservation never spans stores.
When the caller supplies `store_id`, Inventory checks only that store.

## HTTP contract

| Method and path | Access | Owner | Purpose |
| --- | --- | --- | --- |
| `GET /api/locations` | Public | Catalog | List seeded localities for manual selection |
| `GET /api/products?lat=12.9716&lng=77.5946` | Public | Catalog | Browse products across serviceable stores |
| `GET /api/stores/:storeId/products` | Public | Catalog | Browse only the requested store, as required by the evaluator |
| `POST /api/cart/reserve` | Bearer | Inventory | Reserve at an explicit store or allocate by coordinates |
| `POST /api/cart/revalidate` | Bearer | Inventory | Recheck the customer's existing reservations after a location change |

## 2.1 Select a location

The customer can grant browser GPS access or choose a locality from
`GET /api/locations`. Manual selection also works when GPS is denied.

```json
{
  "locations": [
    {"id":"loc_1","name":"Koramangala","city":"Bengaluru","latitude":12.9352,"longitude":77.6245}
  ]
}
```

The client keeps `{latitude, longitude, label}` in `localStorage` for guests
and signed-in customers. It sends coordinates on each location-based request.
There is no address book or location column on `auth.users`.

Validate both coordinates server-side. Reject missing, non-finite or out-of-range
values with `400`. Redis GEO accepts longitude `[-180, 180]` and latitude
`[-85.05112878, 85.05112878]`. Zero is a valid coordinate.

## 2.2 Determine serviceable stores

Catalog owns the seeded **500 dark stores** and predefined localities in
PostgreSQL. Store management is seed-driven. The relevant fields are:

| Table | Fields |
| --- | --- |
| `catalog.stores` | `id`, `name`, `latitude`, `longitude`, `service_radius_m`, `is_active` |
| `catalog.localities` | `id`, `name`, `city`, `latitude`, `longitude` |

Catalog and Inventory use the same discovery function in `internal/geodiscovery/`:

1. Search within the maximum supported delivery radius, ordered by straight-line
   distance. Validate every seeded radius against that maximum.
2. Fetch metadata for all candidates in one `HMGET`.
3. Keep active stores where `distance_m <= radius`. Compare before rounding.
4. Return nearest first, breaking distance ties by store ID. Do not truncate the
   candidate list before checking serviceability and stock.

For a customer at `12.9716, 77.5946`:

| Store | Distance | Radius | Active | Result |
| --- | ---: | ---: | --- | --- |
| `s1` | 1,102 m | 3,000 m | Yes | Eligible, first |
| `s2` | 2,641 m | 2,000 m | Yes | Outside its radius |
| `s3` | 3,841 m | 5,000 m | No | Inactive |
| `s4` | 5,476 m | 7,000 m | Yes | Eligible, second |

## 2.3 Browse products

Catalog reads its own inventory projection in bulk for eligible stores.
For each product, suggest the closest store with at least one available unit.
Browsing makes **no synchronous Inventory call**.

```json
{
  "serviceable": true,
  "products": [
    {"id":"milk","store_id":"s1","availability":"LOW_STOCK","remaining_qty":2},
    {"id":"bread","store_id":"s4","availability":"IN_STOCK"},
    {"id":"eggs","store_id":null,"availability":"OUT_OF_STOCK"}
  ]
}
```

| Projected stock | Availability | `remaining_qty` |
| --- | --- | --- |
| Above the configurable threshold (default 5) | `IN_STOCK` | Omit |
| 1 through the threshold | `LOW_STOCK` | Exact count at the selected store |
| No eligible store has stock | `OUT_OF_STOCK` | Omit |
| Availability cannot be verified | `UNKNOWN` | Omit |

Never sum quantities across stores. For a healthy index with no serviceable
stores, return `200` with `{"serviceable":false,"products":[]}`. This differs
from a serviceable location where particular products are sold out.

## 2.4 Reserve the requested quantity

`POST /api/cart/reserve` accepts exactly one of two request shapes. Both
require a product ID and a positive integer `qty`. Document them as `oneOf`
in OpenAPI. Reject mixed, partial or missing location selectors with `400`.

**Explicit store — evaluator contract**

```json
{"store_id":"s1","product_id":"milk","qty":5}
```

```json
{"reservation_id":"r1"}
```

Only check `s1`. If it has two units, return `409` even if `s4` has five.
This path does not depend on the geographical index.

**Automatic allocation — customer adds to cart**

```json
{"latitude":12.9716,"longitude":77.5946,"product_id":"milk","qty":5,"price_version":4}
```

```json
{"reservation_id":"r2","store_id":"s4","expires_at":"2026-12-25T20:05:00Z"}
```

The client sends coordinates instead of copying Catalog's suggested `store_id`.
It passes the product's `id` as `product_id` and its observed `price_version`
for [price validation](03-catalog-and-cqrs.md#reservation-price).
Inventory resolves candidates at reservation time. No separate availability
endpoint or client-side store selection loop is needed.

```mermaid
sequenceDiagram
    participant C as Client
    participant G as Gateway
    participant I as Inventory
    participant R as Redis
    participant P as Inventory PostgreSQL
    C->>G: Reserve product and quantity
    G->>I: Forward authenticated request
    alt Explicit store
        I->>I: Use only the supplied store
    else Coordinates
        I->>R: GEOSEARCH then HMGET
        R-->>I: Distances and serviceability metadata
        I->>I: Filter and rank candidates
    end
    I->>P: Conditionally reserve full quantity at one candidate
    alt Stock secured
        P-->>I: Commit stock, reservation and outbox together
        I-->>G: Reservation
    else No candidate can supply the quantity
        I-->>G: 409, no inventory change
    end
    G-->>C: Result
```

Both modes share the same reservation engine. Check authoritative stock in
PostgreSQL, trying eligible candidates in order if a nearer store loses a race.
Never split a line, reserve from a stale projection or return success before
commit. For a new flash-sale hold, check [admission](07-gateway-and-resilience.md)
after identifying the candidate and before its stock transaction. A queue
or overload response (`429` with `Retry-After`) never triggers rerouting.

## 2.5 Shared Redis read model

Catalog is the sole writer. Inventory has read-only access to the two live
keys. Neither service reads the other's PostgreSQL schema.

| Key | Redis type | Member or field | Value | TTL |
| --- | --- | --- | --- | --- |
| `geo:stores` | ZSET via `GEOADD` | Store ID | Redis-encoded coordinate score | None |
| `geo:store_metadata` | HASH | Store ID | JSON string: `radius` in meters and `active` boolean | None |

Example snapshot for the four stores above. Redis takes **longitude first**.

```redis
GEOADD geo:stores 77.6000 12.9800 s1 77.6100 12.9900 s2 77.6300 12.9700 s3 77.6400 12.9500 s4
HSET geo:store_metadata s1 '{"radius":3000,"active":true}' s2 '{"radius":2000,"active":true}' s3 '{"radius":5000,"active":false}' s4 '{"radius":7000,"active":true}'
```

Example lookup with a 10 km maximum. Pass the IDs returned by `GEOSEARCH`
to `HMGET` in the same order.

```redis
GEOSEARCH geo:stores FROMLONLAT 77.5946 12.9716 BYRADIUS 10000 m ASC WITHDIST
HMGET geo:store_metadata s1 s2 s3 s4
```

The index contains no stock counts. Product availability remains a Catalog
projection; Inventory owns the authoritative stock rows.

## 2.6 Hydration and recovery

On startup, Catalog checks the index and hydrates it from the seeded store
rows if missing. Reuse the same rebuild path after reseeding or on a detected
miss. No periodic full rebuild or geographical RabbitMQ events are required.

1. A Catalog replica acquires `SET lock:geo:rebuild <unique-token> NX EX 30`.
   Other replicas skip the rebuild. A crashed owner loses its lease after 30 s.
2. Read a consistent PostgreSQL snapshot. Build both temporary keys with a
   unique suffix per attempt. Verify that their IDs match the seed snapshot.
3. Atomically check lock ownership and publish both keys with `RENAME` in a
   Redis script or watched transaction. A stale owner must never overwrite a
   newer snapshot or release another replica's lock. Clean up abandoned temporary keys.
4. Keep the last good pair live until publication. For a lookup spanning a swap,
   retry the read against one snapshot, e.g. watch both keys through the metadata read.

**Empty results are valid only when the index is healthy.** Check for both
keys even when `GEOSEARCH` returns no IDs. Missing or corrupt metadata is an
index failure, not evidence that a store is inactive.

| Condition | Behaviour |
| --- | --- |
| Catalog down, index healthy | Inventory can still discover candidates directly |
| Key missing or candidate metadata invalid | Catalog triggers recovery on a miss. If Inventory detects it first, notify Catalog over authenticated internal HTTP. Return `503` until a valid snapshot is available. |
| Redis unreachable | Location-dependent operations return `503` before changing stock |
| Index healthy, no eligible stores | Browsing returns `serviceable: false`; automatic reservation cannot allocate |

The explicit-store path bypasses discovery only. Protected endpoints still
enforce [Flow 01's session checks](01-authentication.md#16-authenticate-and-authorize-requests).

## 2.7 Change the selected location

With no active reservations, save the new location and reload the catalog.
Otherwise the client sends the proposed coordinates to Inventory through the
Gateway. Identify the customer from the verified JWT, never a request user ID.

```http
POST /api/cart/revalidate
Authorization: Bearer <access_token>
Content-Type: application/json

{"latitude":12.9698,"longitude":77.7500}
```

Resolve serviceability **before any stock mutation**. If discovery fails,
keep the old selection and reservations unchanged. On success, save the new
selection, apply the per-line results and refresh the catalog.

## 2.8 Revalidate each reservation

| Condition | Action | Result |
| --- | --- | --- |
| Current store still serves the new location | Keep the hold even if another store is closer | `RETAINED` |
| Store no longer serves it; another can supply the full quantity | Move the hold to the nearest eligible replacement | `MIGRATED` |
| Store no longer serves it; no replacement has sufficient stock | Release the old hold and report the item | `UNAVAILABLE` |
| Payment has started | Leave the reservation with the checkout saga | Unchanged |

Example: one location change can produce all three cart outcomes.

```json
{
  "items": [
    {"reservation_id":"r1","product_id":"milk","status":"RETAINED","store_id":"s1"},
    {"reservation_id":"r2","product_id":"bread","status":"MIGRATED","store_id":"s4"},
    {"reservation_id":"r3","product_id":"eggs","status":"UNAVAILABLE","store_id":null}
  ]
}
```

- Recheck ownership, active state and expiry under lock. Never revive expired
  reservations or race a payment transition into a second allocation.
- For a migration, debit the destination, restore the source, update the hold
  and record both stock changes in Inventory's outbox **in one transaction per
  reservation**. Preserve the quantity, `unit_price`, `price_version` and
  original `expires_at`.
- A confirmed lack of stock can release a hold. A timeout or database error
  must roll back that line, not mark it unavailable.
- Revalidation is idempotent. Retries must not repeat a transfer, release or
  expiry extension. See [Flow 04's transfer guards and lock ordering](04-inventory-and-reservations.md#location-changes).

## Acceptance checks

| Scenario | Expected result |
| --- | --- |
| GPS denied; guest selects a locality | Same catalog as the equivalent GPS coordinates |
| Store exactly on its radius, inactive store closer | Boundary store included; inactive store excluded |
| Four-store example above | Candidate order `s1`, `s4` |
| Selected store has 0, 1, 5 or 6 units and no fallback | Out of stock, low (1), low (5), in stock without count |
| `s1` has 2 units and `s4` has 5; customer wants 5 | Explicit `s1` returns `409`; automatic mode reserves 5 from `s4` |
| Two stores each have 3 units; customer wants 5 | No split; `409` and no hold |
| Buyers race for the final unit | At most one reservation for that unit; no oversell |
| Missing index during a location change | `503`, no release or transfer |
| Concurrent rebuilds and a crashed lock owner | Only a current lease holder publishes a complete pair |
| Revalidation retried during checkout or expiry | No double release, no extended TTL, no movement of payment-bound stock |
