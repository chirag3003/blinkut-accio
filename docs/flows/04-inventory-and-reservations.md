# Flow 04 — Inventory, reservations and the cart

[All flows](README.md) · **Design finalized** · Implemented except nearest-store reservation (#21), location changes (#22) and the waiting room (#29)

**The cart is a view of the customer's live reservations.** A hold reserves
stock immediately. Expired, released and confirmed holds disappear from the
cart. Keep the reservation records for retries and reconciliation. There is
no `cart_items` table, abandoned-cart cleanup job or automatic re-reservation.

## HTTP contract

All routes require a [verified customer](01-authentication.md#16-authenticate-and-authorize-requests).
Scope reads and mutations to the JWT `sub`. Return `404` for a missing or
other customer's reservation.

| Method and path | Behaviour |
| --- | --- |
| `POST /api/cart/reserve` | Create a hold or return the matching existing hold. `Idempotency-Key` is optional. |
| `GET /api/cart` | Read live reservations, product details, locked prices and deadlines. |
| `PATCH /api/cart/reservations/:id` | Set an absolute positive quantity. |
| `DELETE /api/cart/reservations/:id` | Cancel an active hold. Return `204` on success. |
| `POST /api/cart/revalidate` | Recheck serviceability after a location change, one reservation at a time. |

The evaluator can reserve and check out a single reservation without creating
or fetching a cart. `POST /api/checkout` requires `Idempotency-Key` and accepts
`{"reservation_id":"<uuid>"}`.

## 4.1–4.3 Stock accounting

Inventory owns one PostgreSQL row per `(store_id, product_id)`. Seed and
restock operations introduce units. Other transitions only move them between
counters. No separate movement ledger.

| `inventory` table | Key | Fields |
| --- | --- | --- |
| `stocks` | `(store_id TEXT, product_id TEXT)` | `total_stocked`, `available`, `reserved`, `sold`, `version` as `BIGINT NOT NULL`; `created_at`, `updated_at` |
| `reservations` | `id UUID` | `user_id UUID`, `store_id TEXT`, `product_id TEXT`, `qty BIGINT`, `unit_price BIGINT`, `price_version BIGINT`, `status`, `expires_at`, `payment_deadline`, `order_id`, `payment_attempt_id`, `created_at`, `updated_at` |
| `product_projection` | `product_id TEXT` | [Locally replicated product metadata and pricing](03-catalog-and-cqrs.md#36-event-contracts-and-version-checks) |
| `outbox_events` | `event_id UUID` | [Shared outbox fields](06-rabbitmq-outbox-and-notifications.md#64-service-owned-outboxes), including the immutable envelope and stock version |

Use `TIMESTAMPTZ` for deadlines and timestamps. Payment references and
`payment_deadline` are nullable before checkout. Use a local composite foreign
key from reservations to stocks. No cross-service foreign keys.

Enforce these invariants in PostgreSQL:

```sql
-- inventory.stocks
CHECK (available >= 0 AND reserved >= 0 AND sold >= 0),
CHECK (available + reserved + sold = total_stocked)
```

```sql
-- inventory.reservations
CHECK (qty > 0),
CHECK (unit_price >= 0)
```

| Operation on `q` units | Available | Reserved | Sold | Total stocked |
| --- | ---: | ---: | ---: | ---: |
| Restock | +q | 0 | 0 | +q |
| Reserve or increase | −q | +q | 0 | 0 |
| Release, expire or decrease | +q | −q | 0 | 0 |
| Enter payment or return to active | 0 | 0 | 0 | 0 |
| Confirm payment | 0 | −q | +q | 0 |

Confirmation never deducts available stock a second time. Evaluation setup
[sets the initial stock](03-catalog-and-cqrs.md#320-evaluation-setup);
retries must not apply an additive restock.

## 4.4–4.5 Atomic reservation and retries

### Explicit store — evaluator contract

```http
POST /api/cart/reserve
Authorization: Bearer <token>
Content-Type: application/json

{"store_id":"s1","product_id":"milk","qty":5}
```

```json
{"reservation_id":"<uuid>"}
```

### Automatic allocation

```json
{"latitude":12.9716,"longitude":77.5946,"product_id":"milk","qty":5,"price_version":4}
```

```json
{"reservation_id":"<uuid>","store_id":"s4","expires_at":"2026-12-25T20:05:00Z"}
```

Use exactly one selector: `store_id` or both coordinates. Reject mixed or
incomplete selectors and non-positive or fractional quantities with `400`.
Never substitute another store in explicit mode. Automatic mode uses
[nearest eligible stores](02-location-and-store-discovery.md#24-reserve-the-requested-quantity)
and never splits one reservation across stores.

### Database guards

```sql
CREATE UNIQUE INDEX one_live_reservation_per_product
ON inventory.reservations (user_id, product_id)
WHERE status IN ('ACTIVE', 'PAYMENT_PENDING');
```

The index spans stores. Two simultaneous auto-allocation requests from the
same customer cannot create two live holds for the same product.

```sql
UPDATE inventory.stocks
SET available = available - $3,
    reserved = reserved + $3,
    version = version + 1,
    updated_at = clock_timestamp()
WHERE store_id = $1 AND product_id = $2
  AND $3 > 0 AND available >= $3
RETURNING available, version;
```

At `READ COMMITTED`, a competing updater waits for the writer and rechecks
the predicate against the committed row. With one unit left, only one buyer
can reserve it. Never use a prior availability read as permission to deduct.

### Request sequence

1. Check the optional key scoped to the customer and operation. For a retained
   key, replay the original successful result for a matching request. Return
   `409 IDEMPOTENCY_CONFLICT` for a different payload. Fingerprint the submitted
   selector, not a store chosen later by automatic allocation.
2. Resolve geographical candidates outside the stock transaction if needed.
   A discovery failure is `503`, not sold out. For new flash-sale holds,
   check [Flow 07 admission](07-gateway-and-resilience.md) for the selected
   candidate before opening its stock transaction. Repeat admission for a
   different candidate only after rolling back for confirmed shortage.
3. In a short transaction, serialize competing uses of the same key. Resolve
   any existing live hold **before** rejecting for insufficient stock. Lock
   existing reservations before changing them. Expire overdue holds once.
4. For an active matching store and quantity, return the same reservation
   without extending its TTL. For automatic mode the existing store must still
   be eligible. Conflicting quantity, store or pending checkout returns `409`;
   use `PATCH` or revalidation for intentional changes.
5. For a new hold, validate the [local product and price revision](03-catalog-and-cqrs.md#reservation-price).
   Claim the unique live reservation slot and conditionally debit one candidate.
   Roll back a failed candidate before trying the next. If a concurrent insert
   wins the slot, re-read the winner and apply the same existing-hold rules.
6. Commit the hold, stock counters, outbox event and any successful key mapping
   together. Return success only after commit. If no candidate can supply the
   full quantity, return `409` without creating a hold.

An unkeyed retry after a terminal state is indistinguishable from a new request.
A retained key never creates a replacement for an expired hold. A retry after
reserving the last unit must still find the original successful reservation.

## 4.6 Quantity changes

`PATCH /api/cart/reservations/:id` takes `{"qty":8}`, not a delta. Lock and
validate the owner's unexpired `ACTIVE` row, then compute `new_qty - old_qty`.

| Change | Result |
| --- | --- |
| 5 → 8 | Conditionally reserve 3 more at the same store. On shortage return `409` and preserve the original 5. |
| 5 → 3 | Return 2 units to availability. |
| 5 → 5 | No stock mutation, new version or event. |
| 5 → 0 | `400`; use `DELETE` to cancel. |

Commit the quantity, counters and [StockAdjusted](../events.md#inventory-events)
snapshot atomically. Its signed `quantity_delta` is the change in **available**
stock (`old_qty - new_qty`). The hold stays `ACTIVE`. Preserve the locked unit
price and original `expires_at`. Consecutive identical updates are safe to
retry; absolute quantities alone do not order delayed requests.

## 4.7 Expiry

| Setting | Default |
| --- | ---: |
| Original reservation TTL | 5 minutes |
| Expiry scan interval | 1 second |
| Maximum rows per scan batch | 500 |

Every Inventory replica runs a sweeper. Use partial indexes on `expires_at`
for `ACTIVE` rows and `payment_deadline` for `PAYMENT_PENDING` rows.

```sql
SELECT id FROM inventory.reservations
WHERE status = 'ACTIVE' AND expires_at <= now()
ORDER BY expires_at, id
LIMIT 500 FOR UPDATE SKIP LOCKED;
```

Run a corresponding scan against the payment deadline for pending payments.
Claim and process rows inside the same transaction. Keep batches short and
retry deadlocks as whole transactions. No singleton worker or Redis timer.

**Logical expiry precedes physical release.** Check database time after taking
the reservation lock. Never let a delayed scan permit a late edit, checkout
or confirmation. The sweeper and request path share one guarded expiry operation:

1. Transition only a still-due live row to `EXPIRED` and return its quantity.
2. Only the transaction winning that transition restores stock and inserts
   `ReservationExpired`. Commit all three changes together.
3. For a fresh request blocked by an overdue hold, expire it before claiming
   the replacement. If the replacement fails, the expired hold still needs
   release. Never reuse the old reservation ID for a new hold.

## 4.8 Payment handoff

```mermaid
stateDiagram-v2
    [*] --> ACTIVE: Reserve
    ACTIVE --> RELEASED: Cancel or unfulfillable move
    ACTIVE --> EXPIRED: Original deadline
    ACTIVE --> PAYMENT_PENDING: Start checkout
    PAYMENT_PENDING --> ACTIVE: Failed before original expiry
    PAYMENT_PENDING --> EXPIRED: Failed after expiry or hard timeout
    PAYMENT_PENDING --> CONFIRMED: Paid before payment deadline
```

`CONFIRMED`, `RELEASED` and `EXPIRED` are terminal. Inventory owns the
transition and stock counters. [Checkout](05-checkout-and-payments.md) owns
the order, payment attempts, signed webhooks, provider reconciliation and refunds.
See [Inventory commands](05-checkout-and-payments.md#inventory-commands) for
retry behaviour when the caller cannot tell whether a command committed.

- Start checkout only on an unexpired `ACTIVE` hold. Bind the order and
  payment attempt and return the locked reservation snapshot, including
  `product_name` from the local product projection, before contacting the
  provider. While pending, use the **payment deadline**, not the original
  cart TTL. Block edits and migration.
- Keep the original `expires_at`. Set `payment_deadline` to **10 minutes**
  after payment initiation. Retries of the same attempt never extend it.
  After **30 seconds** without resolution, Checkout queries provider status
  every **15 seconds**. An unavailable provider is not a payment failure.
- On a definitive failure before `expires_at`, restore `ACTIVE` with the
  remaining time and no stock movement. A deliberate retry uses a new attempt
  ID on the same order. At or after `expires_at`, expire and release instead.
- Only a matching pending attempt before its deadline may confirm. Move
  reserved units to sold and append `StockConfirmed` atomically. If the
  deadline wins, release once. A repeated confirmation of the same committed
  payment is a successful no-op.
- A delayed callback for an older attempt cannot confirm or release a newer
  hold. Reconcile ambiguous outcomes before compensation. Refund a captured
  payment that cannot be fulfilled, idempotently. Never revive expired stock.

## 4.9–4.12 Hot products and event delivery

Start with one stock row per store and product. Bound concurrency, database
pool waits and admission through the flash-sale waiting room. Return `429`
with `Retry-After` when shedding load. A timeout is not proof of sellout.
Do not use Redis sold-out markers, stock buckets or a Redis-first write path.

For **every stock mutation**, increment that row's version and append an
[absolute availability event](03-catalog-and-cqrs.md#36-event-contracts-and-version-checks)
in the same transaction. Publish asynchronously after commit. Never hold a
stock lock during an HTTP call, broker publish or Redis lookup.

Example: expiring a five-unit hold restores availability from 95 to 100 at
version 3. Reserving three units next produces 97 at version 4. Publish both
events in order. Catalog may coalesce them to version 4 in a single batch.

`ReservationExpired` and `ReservationReleased` also identify the reservation
by `reservation_id`. [Checkout processes each terminal transition](05-checkout-and-payments.md#523-reservation-events)
independently of Catalog's stock projection. Moving a hold between stores is
not a terminal release.

## 4.13–4.16 Cancellation and reservation-based cart

`DELETE /api/cart/reservations/:id` uses the same guarded release logic as
expiry. An active cancellation produces `RELEASED` and `ReservationReleased`.

| Current state | Response | Stock effect |
| --- | --- | --- |
| `ACTIVE` | `204` | Release once; use expiry semantics if already overdue |
| `RELEASED` or `EXPIRED` | `204` | None |
| `PAYMENT_PENDING` or `CONFIRMED` | `409` | None |
| Unknown or owned by someone else | `404` | None |

### Cart response

`GET /api/cart` joins live reservations to `inventory.product_projection`
locally. Use the reservation's locked price even if the displayed product
metadata has changed. Return server time for countdowns. A payment-pending
line is read-only and uses its payment deadline; do not offer it for a second
checkout. Never create or extend a hold on a read.

```json
{
  "items": [{
    "reservation_id": "r1",
    "product_id": "milk",
    "store_id": "s1",
    "name": "Amul Taaza Milk",
    "image_url": "/images/milk.webp",
    "qty": 3,
    "unit_price": 3000,
    "subtotal": 9000,
    "status": "ACTIVE",
    "expires_at": "2026-12-25T20:05:00Z"
  }],
  "total_items": 1,
  "total_quantity": 3,
  "total_amount": 9000,
  "currency": "INR",
  "server_time": "2026-12-25T20:02:00Z"
}
```

### Location changes

Follow [Flow 02's per-line outcomes](02-location-and-store-discovery.md#28-revalidate-each-reservation).
Resolve candidates first. For each hold, lock the reservation, then lock the
affected stock rows in stable `(store_id, product_id)` order. Choose the
destination by distance, not lock order. Recheck quantity, state and expiry.
Commit source release, destination debit, reservation update and both
`StockAdjusted` events together. The source reports `+qty` available and the
destination `−qty`, each with its own resulting count and version. Preserve
the ID, quantity, price snapshot and expiry. Do not emit `ReservationReleased`
for a successful migration.

Use the reservation ID and expected source store as the transfer guard. A
retry finding the hold already eligible keeps it unchanged; a terminal hold
cannot be released twice. If no store can fulfil it, report `UNAVAILABLE` and
release the hold. A discovery or database error must not discard the line.

## Acceptance checks

| Scenario | Expected result |
| --- | --- |
| 10,000 distinct buyers, 100 units, one store/SKU, no releases | At most 100 units held or sold; `available + reserved + sold = 100` across replicas |
| Commit succeeds but response is lost on the last unit | Retry returns the same ID, no extra deduction or event |
| Concurrent requests for one user and SKU across stores | At most one live reservation across `ACTIVE` and `PAYMENT_PENDING` |
| Repeated `PATCH`, failed increase, `qty: 0` | No duplicate delta, no partial increase, no TTL extension; zero rejected |
| Sweeper, lazy expiry and cancellation race | Exactly one stock restoration and one terminal release event |
| Payment fails before vs. after original TTL | Hold returns to `ACTIVE` with remaining time vs. expires and releases |
| Payment success races the hard deadline | Exactly one terminal outcome; late capture reconciled without overselling |
| Store transfer races checkout | No partial transfer or migration of a payment-bound hold |
| User returns after all holds expire | Empty cart even before sweeper cleanup; no automatic stock claim |
| RabbitMQ unavailable | Committed holds retain their outbox records; Catalog catches up after recovery |
