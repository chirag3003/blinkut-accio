# Flow 05 — Checkout saga, orders and payments

[All flows](README.md) · [Inventory and reservations](04-inventory-and-reservations.md) · [OpenAPI](../openapi.yaml) · **Design finalized** · Partly implemented (checkout, webhook, confirmation)

**One reservation creates at most one order. Only one payment attempt can
fulfil it.** Checkout returns `PENDING` after initiating payment. It returns
`CONFIRMED` only after payment has succeeded **and** Inventory has committed
the sale for that same attempt. A timeout alone never justifies a refund.

## HTTP contract

All public paths go through the Gateway. Apply [Flow 01's authorization rules](01-authentication.md#16-authenticate-and-authorize-requests).
Checkout verifies the JWT and scopes customer operations to `sub`. Use `404`
for missing or another customer's resources. Example IDs are placeholders.

| Method and path | Credential | Success |
| --- | --- | --- |
| `POST /api/checkout` | Bearer and required `Idempotency-Key` | Order `id` and `status`; use the same endpoint for a deliberate payment retry |
| `GET /api/orders/:id` | Bearer | Current committed order status |
| `POST /api/payments/webhook` | `X-Signature` over timestamp and raw body | `200` after durable receipt, including accepted duplicates |

Start with the `reservation_id` returned by [POST /api/cart/reserve](04-inventory-and-reservations.md#explicit-store--evaluator-contract).
Neither a cart ID nor a client-supplied amount is required.

```http
POST /api/checkout
Authorization: Bearer <token>
Idempotency-Key: checkout-101-attempt-1
Content-Type: application/json

{"reservation_id":"r1"}
```

```json
{"id":"ord_101","status":"PENDING"}
```

## 5.1–5.3 Checkout orchestration

Checkout coordinates the saga using its own PostgreSQL schema. Inventory owns
the reservation, deadlines and stock. An embedded mock provider owns the
payment outcome. Never read another service's tables or hold a database
transaction open across HTTP calls, provider operations or broker publication.

```mermaid
sequenceDiagram
    participant C as Customer
    participant G as Gateway
    participant O as Checkout
    participant I as Inventory
    participant P as Embedded mock provider
    C->>G: POST /api/checkout with reservation ID and key
    G->>O: Forward authenticated request
    O->>O: Commit key, order, attempt and saga
    O->>I: Bind reservation to customer, order and attempt
    I-->>O: PAYMENT_PENDING, locked snapshot and deadline
    O->>O: Save snapshot and saga progress, enqueue OrderCreated once
    O->>P: Initiate payment with stable attempt ID
    P-->>O: Provider payment ID
    O->>O: Commit PENDING and complete the key
    O-->>G: Order ID and status
    G-->>C: PENDING
    P->>G: Delayed signed payment.succeeded
    G->>O: Forward original bytes and signature
    O->>O: Commit webhook inbox receipt
    O-->>G: 200
    G-->>P: 200
    O->>O: Apply payment outcome and schedule confirmation
    O->>I: Confirm the bound attempt
    I-->>O: Sale committed for this attempt
    O->>O: Commit CONFIRMED, completed saga and OrderConfirmed outbox record
    C->>G: GET /api/orders/ord_101
    G->>O: Read owned order
    O-->>G: CONFIRMED
    G-->>C: CONFIRMED
```

Persist the intent and stable identifiers **before** each external operation.
On a definitive bind rejection, end initiation without charging or emitting
`OrderCreated`. An invalid request must never claim another customer's
reservation or leave a permanent `PROCESSING` key. On an ambiguous result,
recover the same attempt. Do not report successful initiation prematurely.

## 5.4–5.6 and 5.24 Request retries and payment retries

A **request retry** reuses the key. A **payment retry** uses a new key after
the previous attempt failed and Inventory restored the hold to `ACTIVE`.
Fingerprint the validated request, including `reservation_id`, independently
of JSON whitespace. Scope keys to `(user_id, idempotency_key)`.

| Request or state | Behaviour |
| --- | --- |
| Missing/empty key or invalid request | `400`; do not start a saga |
| Same key, different fingerprint | `409 IDEMPOTENCY_CONFLICT` |
| Same request while initiation is `PROCESSING` | `409 CHECKOUT_IN_PROGRESS` with `Retry-After: 1` |
| Same completed request | Return the same order ID and **current** status, even after a later attempt |
| New key, first eligible checkout | Create one order, attempt and saga |
| Different keys race to initiate | Serialize by reservation; the loser must not create a second live attempt |
| New key, order already `PENDING` or `CONFIRMED` | Associate the key with the existing result; never charge again |
| New key, `PAYMENT_FAILED` and hold still active | Create a new attempt and saga on the same order |
| New attempt against an expired reservation | `409 RESERVATION_EXPIRED`; never revive the hold |

Atomically claim the key and create the initial order, payment attempt and
saga in one local transaction. On a retry, lock the existing order and apply
the same rules. A prior read alone cannot arbitrate concurrent inserts.
Retain accepted keys for the **order's lifetime**, without an `expires_at`.
`COMPLETED` on a key means initiation finished, not that the order was paid.

## 5.7–5.8 Storage and crash recovery

Use UUIDs for internal IDs, opaque `TEXT` for store and product IDs, `BIGINT`
for quantities and integer paise, and `TIMESTAMPTZ` for instants. All tables
below belong to `checkout`. References to Inventory and Gateway are identifiers,
not cross-service foreign keys.

| Table | Important fields and constraints |
| --- | --- |
| `orders` | `id`, `user_id`, unique `reservation_id`, `status`, current and fulfilling attempt IDs, latest accepted snapshot, event version, creation/update/confirmation times |
| `payment_attempts` | `id`, `order_id`, provider `payment_id`, immutable snapshot, payment and refund statuses, payment deadline, `refund_id`, `refund_reason`, `refund_requested_at`, `refunded_at` |
| `sagas` | `id`, `order_id`, unique `payment_attempt_id`, `current_step`, `status`, `retry_count`, `next_retry_at`, `lease_owner`, `lease_expires_at`, `last_error`, timestamps |
| `idempotency_keys` | Unique `(user_id, idempotency_key)`, `request_hash`, `order_id`, associated attempt, `status`, `created_at` |
| `webhook_inbox` | Unique `event_id`, type, payment and attempt IDs, payload, status, retry/lease fields, error, receipt and processing times |
| `outbox_events` | Unique event ID, order ID and version, event type, payload, correlation and publication state |
| Mock provider records | Payments unique by attempt ID, full refunds unique by refund key, and durable `mock_webhook_deliveries`; accessed through the mock's own operations |

Enforce at most one initiating or pending payment per order in PostgreSQL.
Keep the order closed to new attempts while confirmation or compensation is
unresolved. Multiple attempts may eventually report capture; only the
fulfilling attempt may account for the sale.

### Recovery worker

Each Checkout replica scans every **5 seconds** for up to **100** due sagas.
Use `FOR UPDATE SKIP LOCKED` to claim work with a renewable **30-second lease**.
Commit the claim, perform the operation, then persist progress only if the
worker still owns that claim. Use a fresh ownership token per claim. Expired
leases allow recovery without a client retry. The request path and workers
respect the same ownership rules.

| Last durable step | Recovery action |
| --- | --- |
| `ORDER_CREATED` | Bind the same reservation, order and attempt in Inventory |
| `INVENTORY_LOCKED` | Initiate or recover the same provider payment using the attempt ID |
| `PAYMENT_INITIATED` | Await the callback or reconcile when due |
| `PAYMENT_SUCCEEDED` | Retry the idempotent Inventory confirmation |
| `INVENTORY_CONFIRMED` | Finalize the order, fulfilling attempt, saga and outbox atomically |
| Compensation in progress | Resume the guarded failure command or reconcile the existing refund |

If a remote operation committed just before a crash, repeating it must recover
its result. A lease alone cannot prevent this duplicate call. Persist errors
and retry times; expose stuck work for investigation.

## 5.9–5.11 Order, payment and refund states

| Order status | Meaning and next action |
| --- | --- |
| `PROCESSING` | Initial or retry initiation is underway |
| `PENDING` | Payment initiated; also covers captured payment awaiting Inventory confirmation |
| `PAYMENT_FAILED` | Inventory restored the active hold; allow a deliberate retry while valid |
| `CONFIRMED` | Inventory sold the units for the recorded fulfilling attempt |
| `EXPIRED` | Hold expired without fulfilment |
| `CANCELLED` | Retryable hold released, for example by removing it from the cart |
| `REFUND_PENDING` | Captured payment cannot fulfil the order; compensation is outstanding |
| `REFUNDED` | Full refund completed for an unfulfilled order |

Track the two financial states independently **per attempt**:

- `payment_status`: `CREATED` → `PENDING` → `SUCCEEDED`, `FAILED` or
  `TIMED_OUT`. A timeout describes the application deadline, not proof of
  non-payment. A late capture can follow `FAILED` or `TIMED_OUT`.
- `refund_status`: `NONE` → `PENDING` → `REFUNDED` or `FAILED`. Recover
  failed refunds without erasing the original successful capture.

When Inventory binds an attempt, freeze `reservation_id`, `store_id`,
`product_id`, `product_name`, `qty`, `unit_price`, `price_version`,
`amount = qty × unit_price` and `currency = INR` before initiating payment.
Inventory supplies the name from its local projection and the
[reservation price](03-catalog-and-cqrs.md#reservation-price).
A retry after an allowed [quantity change](04-inventory-and-reservations.md#46-quantity-changes)
or [store migration](02-location-and-store-discovery.md#28-revalidate-each-reservation)
gets a fresh snapshot. Update the order's details, never the prior attempt's.

Example: A1 fails for two ₹30 packs. The customer changes the hold to three
packs and A2 confirms for ₹90. If A1 later succeeds, refund **₹60** to A1.
The order stays `CONFIRMED` for A2 and Inventory sells exactly three packs.

## 5.12–5.15 Mock provider and scheduled delivery

Use only the embedded mock provider. It sends real HTTP callbacks through
the Gateway. Checkout uses provider operations to initiate, query and refund
payments. It cannot infer a payment outcome from a delivery result.

Simulation is server-controlled. Persist the selected scenario on first
initiation so a retry with the same `payment_attempt_id` returns the same
payment ID and schedule. Keep the evaluator's public request bodies unchanged.

| Profile or scenario | Behaviour |
| --- | --- |
| `mixed` | Normal operation: configurable delays and occasional failures |
| `success` / `failure` | Deterministic success for baseline load tests or failure for compensation tests |
| `duplicate` / `missing` | Deliver the same event more than once or resolve payment without a callback |
| `timeout` / `late_success` | Remain unresolved through the deadline or capture afterwards |
| `manual` | Controlled external callback testing, without competing automatic delivery |

The evaluation brief specifies signed callbacks, not a failure percentage or
who sends every test callback. Profiles are test controls, not required API fields.

Persist payment state and scheduled work together. For each event, store a
stable ID, payment ID, type, immutable body, schedule, delivery status,
attempt count, next retry, lease, last error and delivery time. Payment status
queries must work even when delivery never succeeds.

| Delivery setting | Initial value |
| --- | --- |
| Scan interval / maximum batch | 200 ms / 100 deliveries |
| Concurrent HTTP calls per replica | 25 |
| HTTP timeout / claim lease | 3 s / 30 s |
| Maximum attempts | 8 including the first delivery |
| Backoff | Exponential with jitter, starting at 1 s and capped at 60 s |

Claim due rows with `SKIP LOCKED`, commit, then send. Mark `2xx` delivered.
Retry network errors, timeouts, `408`, `429` (respect `Retry-After`) and `5xx`.
Quarantine permanent rejections such as `400`, `401`, `403` and exhausted
deliveries as `DEAD_LETTER` in PostgreSQL. Preserve them for inspection and
replay. Each redelivery signs the **same bytes and event ID** at delivery time.

## 5.16–5.18 Signed webhook and transactional inbox

```http
POST /api/payments/webhook
Content-Type: application/json
X-Signature: t=<unix_seconds>,v1=<hex_digest>

{
  "event_id": "evt_123",
  "event_type": "payment.succeeded",
  "order_id": "ord_101",
  "payment_id": "pay_456",
  "payment_attempt_id": "attempt_789",
  "amount": 9000,
  "currency": "INR",
  "occurred_at": "2026-12-25T20:01:05Z"
}
```

The four event types are `payment.succeeded`, `payment.failed`,
`refund.succeeded` and `refund.failed`. All use the same flat
[webhook schema](../openapi.yaml). The provider generates `event_id` per
distinct outcome and `payment_id` per payment. Checkout supplies `order_id`
and `payment_attempt_id`. `occurred_at` is the original UTC event time.

1. [Gateway](07-gateway-and-resilience.md#710-payment-webhook-protection)
   checks the 16 KiB limit, JSON media type, signature format and timestamp.
   Forward the original header and bytes. Checkout verifies before decoding JSON.
   Compute `hex(HMAC-SHA256(secret, ASCII(t) + "." + raw_body))` and compare
   in constant time. Supply the prescribed evaluation secret through
   `PAYMENT_WEBHOOK_SECRET` on the deployment. Never log the secret.
2. Reject missing, malformed or invalid signatures and delivery timestamps
   more than **5 minutes** in the past or future with `401`. Apply this window
   to `t`, not `occurred_at`. Reject invalid payloads with `400`.
3. Insert the validated event as `RECEIVED` in `webhook_inbox`. Return `200`
   only after commit or recognition of an already accepted duplicate. Never
   overwrite the original receipt. Return `503` if durable receipt is uncertain.
4. A leased worker processes receipts asynchronously. Check the order,
   attempt, provider payment ID, snapshot amount, currency and allowed
   transition. If a callback beats persistence of the provider ID, defer it
   until the association is verifiable. Quarantine mismatches without advancing
   the order.
5. Commit the outcome, saga progress, any corresponding outbox rows and inbox
   `PROCESSED` marker together. On failure roll back, retry with backoff and
   retain exhausted receipts for replay. Provider delivery and inbox processing
   have separate retry histories.

## 5.19–5.21 Reconciliation, confirmation and compensation

After **30 seconds** without resolution, query the provider every **15 seconds**.
Webhooks and queries feed the same outcome processor. Lock the order and
attempt, check the current binding and apply one guarded transition. Duplicate
successes or failures are no-ops. A stale failure cannot undo a capture.
Do not coalesce payment events or assume they arrive in order.

### Inventory commands

Use authenticated internal HTTP with the reservation, order and attempt IDs.
Inventory enforces [Flow 04's payment handoff](04-inventory-and-reservations.md#48-payment-handoff)
under the reservation lock. Each command must be safe to repeat after a lost
response. An older attempt cannot rebind, release or confirm a newer one.

| Condition | Inventory and Checkout behaviour |
| --- | --- |
| Bind an owned, unexpired `ACTIVE` hold | Move to `PAYMENT_PENDING`; return the locked snapshot and a deadline 10 minutes from initiation. Replays never extend it. |
| Payment fails before the original 5-minute TTL | Restore `ACTIVE` for the remaining time without moving stock. Mark order `PAYMENT_FAILED`. |
| Payment fails at or after original expiry | Expire and return stock once. Mark order `EXPIRED`. |
| Unresolved past original expiry | Keep the pending hold until its payment deadline. Provider unavailability is not a failure result. |
| Pending deadline reached | Expire and release once if still pending. Record `TIMED_OUT` for an unresolved payment; reconcile late captures. |
| Matching capture while pending and before deadline | Confirm once, moving reserved units to sold. Never decrement available stock again. |
| Already confirmed for this attempt | Return success even after the deadline. Complete the local order if necessary. |
| Released, expired or bound to a different attempt | Return a machine-readable conflict. Reconcile the binding and compensate an unfulfillable capture. |

Example confirmation command:

```http
POST /internal/reservations/r1/confirm
Content-Type: application/json

{"order_id":"ord_101","payment_attempt_id":"attempt_789"}
```

On a timeout, open circuit or `5xx`, keep the order `PENDING` and retry the
same command. **Inventory may already have committed.** A `200` for the same
attempt proves fulfilment. A definitive `409` requires checking its outcome
code before taking action. Never infer failure from the local clock alone.

### Full refunds

Refund only a captured payment that cannot fulfil the order. This includes
a late capture after release or a superseded attempt. Persist the compensation
step and `refund_status = PENDING` first. Use `refund:{payment_id}` for every
request for that full refund. The provider must recognize the key and return
the existing refund on a retry. Use the original attempt's amount.

Resolve through `refund.succeeded`, `refund.failed` or a provider status query.
Reconcile an ambiguous response before retrying. A failed or exhausted refund
remains visible and recoverable. Never mark it `REFUNDED` without positive
confirmation. Only change the **order** to `REFUND_PENDING` or `REFUNDED` when
it cannot be fulfilled; compensation for an older attempt is independent.

## 5.22 Order status

`GET /api/orders/:id` reads Checkout PostgreSQL by order ID and authenticated
owner. Return `404` for a missing or foreign order. Show the current attempt
or, after confirmation, the fulfilling attempt. Use per-user polling limits;
suggest a **2-second** interval while pending. No Redis order cache or calls
to Inventory or the provider on this path.

```json
{
  "id": "ord_101",
  "status": "CONFIRMED",
  "reservation_id": "r1",
  "store_id": "s1",
  "product_id": "milk",
  "qty": 3,
  "unit_price": 3000,
  "amount": 9000,
  "currency": "INR",
  "payment_status": "SUCCEEDED",
  "refund_status": "NONE",
  "created_at": "2026-12-25T20:01:00Z",
  "confirmed_at": "2026-12-25T20:01:06Z"
}
```

## 5.23 Reservation events

Consume `ReservationExpired` and `ReservationReleased` individually by
`reservation_id`. Catalog may [coalesce availability snapshots](03-catalog-and-cqrs.md#311313-checkpoints-batching-and-failover);
Checkout must preserve each reservation outcome. Ignore `StockAdjusted`:
quantity edits and successful transfers leave the hold live. Deduplicate
redeliveries and guard against stale bindings.

| Local order | Action |
| --- | --- |
| `PAYMENT_FAILED` | Expiry → `EXPIRED`; release → `CANCELLED` |
| Initiating or pending | Reconcile the active saga and any capture before finalizing the outcome |
| `CONFIRMED` | Preserve confirmation and flag a contradictory terminal event |
| No order for this reservation | No action |

## 5.25 Business events

Append one outbox record **in the same local transaction** as each business
transition. Publish asynchronously after commit in order per `order_id`.
Use a stable event ID across retries and advance the order's event version
once per emitted event. Internal locks, worker retries and saga steps belong
in correlated logs and traces.

| Event | Emit when |
| --- | --- |
| `OrderCreated` | The first attempt successfully binds the reservation; once per order |
| `OrderConfirmed` | The fulfilling attempt and Inventory confirmation are committed locally |
| `PaymentFailed` | A distinct failed payment outcome is applied |
| `OrderExpired` | The order expires without fulfilment |
| `OrderCancelled` | A retryable order loses its hold through cancellation |
| `RefundInitiated` | Compensation starts for a captured payment |
| `RefundCompleted` | The provider confirms the full refund |

Use the [common envelope and self-contained order snapshot](../events.md#checkout-events).
Payment and refund events identify the affected attempt, even if another
attempt fulfilled the order. `PaymentFailed` includes retry eligibility and
the original expiry so the worker can suppress stale retry advice.
Example `OrderConfirmed` record:

```json
{
  "event_id": "d0388353-b37e-4200-ba16-fca9f7de100f",
  "event_type": "OrderConfirmed",
  "schema_version": 1,
  "producer": "checkout",
  "aggregate_type": "order",
  "aggregate_id": "ed948188-4e55-4e28-8112-2c59fb719d1e",
  "aggregate_version": 2,
  "correlation_id": "corr_123",
  "causation_id": null,
  "occurred_at": "2026-12-25T20:01:06Z",
  "data": {
    "order_id": "ed948188-4e55-4e28-8112-2c59fb719d1e",
    "user_id": "a72d798d-3e17-4ab9-b68a-b0f0575c45ad",
    "reservation_id": "b725fd40-52d6-4bc7-8f59-ee9b39205db7",
    "payment_attempt_id": "0dbc23fe-4d19-469c-bfbf-5434420e3a2c",
    "store_id": "s1",
    "product_id": "milk",
    "product_name": "Amul Taaza Milk",
    "qty": 3,
    "unit_price": 3000,
    "amount": 9000,
    "currency": "INR"
  }
}
```

## Acceptance checks

| Scenario | Expected result |
| --- | --- |
| Evaluation token → reserve → checkout → poll | `id` and `status` on initiation; successful payment and sale eventually yield `CONFIRMED` |
| Same key races across replicas, then response is lost | One initiation. Concurrent duplicate gets `409` and `Retry-After`; later retry returns current order |
| Key reused for another reservation; different keys race for one reservation | `409 IDEMPOTENCY_CONFLICT` for conflicting reuse; one order and at most one live attempt |
| Another customer checks out or polls the order | `404`, no charge or disclosure |
| Crash after binding or provider creation, before local commit | Lease recovery resumes with the same IDs, deadline and payment |
| Tampered bytes, invalid signature, stale or future timestamp | `401`, no receipt or state mutation |
| Correctly signed event with the wrong amount or attempt | No confirmation; mismatch retained for investigation |
| Duplicate callback, lost acknowledgement or worker crash after receipt | One durable receipt per event and one application of its business effect |
| Missing webhook or webhook races reconciliation | Status lookup recovers the outcome; one stock confirmation and one `OrderConfirmed` |
| Failure before vs. after original expiry | Hold restored with remaining TTL vs. released once; no refund without capture |
| Confirmation committed but response lost; retry arrives past deadline | Same-attempt success, no duplicate sale or refund |
| Hard timeout, units subsequently sold elsewhere, late capture | No resurrection; one full refund of the unfulfilled payment |
| A1 succeeds late after A2 confirmed a different quantity | A1 refunded at its original amount, A2 and the order remain confirmed |
| Refund acknowledgement or callback lost | Query or retry with the same refund key; at most one successful refund |
| Expiry or cancellation after a failed attempt | Order converges to `EXPIRED` or `CANCELLED`, even without a client retry |
| RabbitMQ outage during confirmation | Order remains readable; committed outbox record is published after recovery |
