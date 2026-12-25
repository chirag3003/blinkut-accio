# RabbitMQ event contracts

[Version 1 JSON Schema](events.schema.json) · [Routing, recovery and notifications](flows/06-rabbitmq-outbox-and-notifications.md) · **Implementation pending**

Each row below specifies a business event or heartbeat, its topic routing key
and the contents of `data`. The producing service writes the envelope to its
outbox in the same transaction as the change. The relay sends the stored
envelope to the producer's exchange. [Payment webhooks](flows/05-checkout-and-payments.md#516518-signed-webhook-and-transactional-inbox)
are signed HTTP requests with a separate [OpenAPI schema](openapi.yaml).

## Common envelope

| Field | Contract |
| --- | --- |
| `event_id` | UUID of this event. Retries and replay retain it. |
| `event_type`, `schema_version` | PascalCase event name and integer contract revision, currently `1` |
| `producer` | `inventory`, `catalog` or `checkout` |
| `aggregate_type`, `aggregate_id` | Entity and ordering identity, scoped to the producer. Stock uses a JSON object to preserve both opaque IDs. |
| `aggregate_version` | Increasing version for that identity. Independent of schema revision and broker offset. |
| `correlation_id` | Request or workflow ID carried across service boundaries |
| `causation_id` | Direct triggering event's UUID or `null` when there is no parent event |
| `occurred_at` | Original UTC business timestamp, unchanged by retries |
| `data` | Self-contained event facts. No bearer tokens, phone numbers, provider secrets or rendered notifications. |

Validate the envelope and event-specific fields before applying an effect.
Unknown schema versions, unsupported types and malformed messages go to the
owning consumer's [dead-letter storage](flows/06-rabbitmq-outbox-and-notifications.md#620621-dead-letters-and-targeted-replay).
Known events irrelevant to that consumer can advance its checkpoint without
a business mutation.

## Inventory events

`inventory.events` → `inventory.stream`. Stock events use `aggregate_type`
`stock` and `aggregate_id = {"store_id":"s1","product_id":"milk"}`. Order
and increment versions independently for each pair. Catalog projects **every**
stock event's nonnegative `available_qty` as the absolute post-mutation count.
Checkout consumes only the two terminal reservation events below.

| Event | Routing key | Additional fields and meaning |
| --- | --- | --- |
| `StockInitialized` | `stock.initialized` | Initial or explicitly reset stock; no additive restock on evaluation retry |
| `StockReserved` | `stock.reserved` | `reservation_id`, `qty` held at creation |
| `StockAdjusted` | `stock.adjusted` | `reservation_id`, `reason`, signed `quantity_delta` in available units; the hold remains live |
| `ReservationReleased` | `reservation.released` | `reservation_id`, `qty` returned on terminal release; Checkout checks for cancellation |
| `ReservationExpired` | `reservation.expired` | `reservation_id`, `qty` returned on expiry; Checkout reconciles the order |
| `StockConfirmed` | `stock.confirmed` | `reservation_id`, `qty` moved from reserved to sold. Availability does not decrease again. |
| `StockReplenished` | `stock.replenished` | Result of adding stock |

`quantity_delta` describes the change in **available** stock. It is positive
for `QUANTITY_DECREASED` and `MIGRATION_SOURCE`, negative for
`QUANTITY_INCREASED` and `MIGRATION_DESTINATION`. A move produces two
events with the same reservation and correlation IDs but separate stock
identities, event IDs and versions. No cross-store delivery order is assumed.
Never apply the delta to a projection.

Example: reducing a hold from five packs to three returns two packs.

```json
{
  "event_id": "5ba831b5-c84d-4950-bdb7-b671b1c81e3a",
  "event_type": "StockAdjusted",
  "schema_version": 1,
  "producer": "inventory",
  "aggregate_type": "stock",
  "aggregate_id": {"store_id":"s1","product_id":"milk"},
  "aggregate_version": 13,
  "correlation_id": "corr_123",
  "causation_id": null,
  "occurred_at": "2026-12-25T20:00:30Z",
  "data": {
    "reservation_id": "b725fd40-52d6-4bc7-8f59-ee9b39205db7",
    "reason": "QUANTITY_DECREASED",
    "quantity_delta": 2,
    "available_qty": 97
  }
}
```

### Inventory heartbeat

`InventoryHeartbeat` uses `inventory.heartbeat` on the same exchange and
stream, with its own sequence independent of stock versions. Catalog uses
`occurred_at` to detect stale heartbeats, even during replay. Each entry
identifies a degraded stock key and the minimum version needed for recovery.
Report at most 100 entries. Set `overflow` when more keys are affected; a
partial report cannot establish that omitted keys are healthy.

```json
{
  "event_id": "cbc990c7-8ffa-4539-b8d3-63b90ab4c7f5",
  "event_type": "InventoryHeartbeat",
  "schema_version": 1,
  "producer": "inventory",
  "aggregate_type": "heartbeat",
  "aggregate_id": "inventory",
  "aggregate_version": 42,
  "correlation_id": "corr_heartbeat_42",
  "causation_id": null,
  "occurred_at": "2026-12-25T20:00:45Z",
  "data": {
    "oldest_unpublished_age_ms": 15000,
    "blocked_aggregates": [
      {"store_id":"s1","product_id":"milk","required_version":13}
    ],
    "overflow": false
  }
}
```

## Catalog events

`catalog.events` → `catalog.stream` → Inventory product projector.
Use `aggregate_type = product`, the product ID string as `aggregate_id`
and Catalog's `price_version` as `aggregate_version`.

| Event | Routing key | `data` |
| --- | --- | --- |
| `ProductUpdated` | `product.updated` | `name`, `brand`, `image_url`, `quantity`, `unit`, `selling_price`, `is_active`, `is_flash_sale` |

`quantity` describes pack size, not stock. `selling_price` is integer paise.
See [Flow 03](flows/03-catalog-and-cqrs.md#36-event-contracts-and-version-checks)
for complete `ProductUpdated` and `StockReserved` examples.

## Checkout events

`checkout.events` → `checkout.stream` for all seven types. Bind the durable
`notification.queue` only to the six keys marked **yes**. Use
`aggregate_type = order` and the order UUID as `aggregate_id`. Every event
increments the order event version, including compensation for an older attempt.

All seven carry `order_id` (equal to `aggregate_id`), `user_id`, `reservation_id`,
`store_id`, `product_id`, `product_name`, `qty`, `unit_price`, `amount` and
`currency`. Monetary fields are integer paise; `amount = qty × unit_price`.
Always copy the affected attempt's snapshot. See the
[OrderConfirmed example](flows/05-checkout-and-payments.md#525-business-events).

| Event | Routing key | Notify | Additional facts |
| --- | --- | --- | --- |
| `OrderCreated` | `order.created` | No | First successful binding only |
| `OrderConfirmed` | `order.confirmed` | Yes | Fulfilling `payment_attempt_id` |
| `PaymentFailed` | `payment.failed` | Yes | `payment_attempt_id`, `retry_eligible` and original reservation `expires_at` |
| `OrderExpired` | `order.expired` | Yes | Reservation can no longer fulfil the order |
| `OrderCancelled` | `order.cancelled` | Yes | Retryable order's hold was released |
| `RefundInitiated` | `refund.initiated` | Yes | `payment_attempt_id`, `refund_id` when already assigned |
| `RefundCompleted` | `refund.completed` | Yes | `payment_attempt_id`, `refund_id` |

Only suggest a retry if it was eligible at the time of failure and the
original deadline has not passed at delivery. A full refund belongs to one
attempt. Until a provider refund ID is available, match by that attempt,
never just by order ID.
