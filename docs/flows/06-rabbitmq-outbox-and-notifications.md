# Flow 06 — RabbitMQ, transactional outbox and notifications

[All flows](README.md) · [Event contracts](../events.md) · [Version 1 schema](../events.schema.json) · **Design finalized** · Implementation pending

**Commit the business change and its event together. Publish after commit.
Acknowledge consumption only after a durable local commit.** Delivery is
at least once. Repeating an event must not repeat its business effect.

For example, a customer can see `CONFIRMED` while RabbitMQ is unavailable.
Checkout has already committed the order and `OrderConfirmed` together. When
the broker recovers, the relay publishes that event, the Notification worker
persists a delivery job and the mock provider sends one confirmation.

## 6.1–6.3 Topology and envelope

```mermaid
flowchart LR
    I[Inventory outbox] --> IE[inventory.events]
    IE --> IS[inventory.stream]
    IS --> CP[Catalog stock projector]
    IS --> CC[Checkout reservation consumer]
    C[Catalog outbox] --> CE[catalog.events]
    CE --> CS[catalog.stream]
    CS --> IP[Inventory product projector]
    O[Checkout outbox] --> OE[checkout.events]
    OE --> OS[checkout.stream]
    OE -->|Six explicit bindings| NQ[notification.queue]
    NQ --> N[Notification consumer]
    N --> DB[(notification.deliveries)]
    DB --> W[Delivery worker]
    W --> M[Mock provider]
```

Use AMQP 0-9-1, one durable topic exchange and one unpartitioned stream per
producer. Bind each stream to its own exchange with `#`. One publish routes
to all matching destinations. Reading `checkout.stream` for replay does not
publish to `notification.queue`.

| Exchange | Stream | Ordering identity | Readers |
| --- | --- | --- | --- |
| `inventory.events` | `inventory.stream` | Stock: `(store_id, product_id)`; heartbeat has its own identity | Catalog and Checkout, with independent checkpoints |
| `catalog.events` | `catalog.stream` | `product_id` | Inventory |
| `checkout.events` | `checkout.stream` | `order_id` | Replay and downstream consumers |

The [event catalog](../events.md) defines routing keys, payloads and the
common envelope. `schema_version` describes the contract. `aggregate_version`
orders an entity's changes. A stream offset identifies a delivery in the log.
The same `event_id` can appear at more than one offset.

## 6.4 Service-owned outboxes

Inventory, Catalog and Checkout each own an `outbox_events` table. Share
envelope types in `internal/events/` and relay behaviour in `internal/outbox/`.
Build the complete event using the values written by the business transaction.
Never reconstruct an older event by reading the aggregate at publish time.

| Columns | PostgreSQL types and purpose |
| --- | --- |
| `event_id` | UUID primary key, unchanged across attempts |
| `aggregate_type`, `aggregate_id`, `aggregate_version` | `TEXT`, `JSONB`, `BIGINT`; identify one version of one aggregate |
| `event_type`, `routing_key`, `payload` | `TEXT`, `TEXT`, `JSONB`; immutable routing metadata and complete envelope |
| `status`, `attempt_count`, `next_retry_at` | `TEXT`, `INTEGER`, `TIMESTAMPTZ`; publication and retry state |
| `lease_owner`, `lease_expires_at` | UUID claim token and `TIMESTAMPTZ` expiry |
| `last_error`, `created_at`, `published_at` | Diagnostic text and `TIMESTAMPTZ` timestamps |

Allocate versions under the same write serialization as the aggregate. A
later version must not commit ahead of an earlier one. Enforce uniqueness
on `(aggregate_type, aggregate_id, aggregate_version)`. Index unpublished
versions by aggregate, due work by retry time and cleanup by `published_at`.
The indexed metadata must agree with the immutable envelope.

## 6.5–6.8 Polling, leadership, confirmations and ordering

Each producer elects **one active relay** across its replicas with a distinct
PostgreSQL session advisory lock on a dedicated connection. Standbys retry
with jitter. HTTP traffic continues on all replicas. On session loss stop
publishing, close the publishing channel and let the successor recover expired
claims. Use a different lock from the service's projector.

1. Find the **earliest unpublished version per aggregate**, including rows
   that are leased, waiting for retry or quarantined. Only then filter for
   eligible work. A later eligible row must never bypass an earlier blocked
   row. `SKIP LOCKED` on its own is insufficient.
2. Claim up to **100 distinct aggregates** in a short transaction and commit.
   Process at most one unconfirmed version of each aggregate. Never hold row
   locks across a broker call.
3. Publish persistent messages with `mandatory=true` on a confirm-enabled
   channel. Track each channel publication sequence number against the event
   ID and claim token. Correlate returns by event ID. Check required bindings
   separately: mandatory publication detects **zero** routes, not a missing
   second route when another one matched.
4. Collect individual or grouped confirmations, allowing **5 seconds** for
   the batch. Apply a result only to the matching current claim. Persist
   successful results before making the next version eligible. Do not roll
   back unrelated successes because one event failed.
5. Immediately drain more eligible work after **any** productive batch, even
   a partial one. Only back off when idle: **50 → 100 → 200 ms** maximum.
   Reset on progress. Avoid a busy loop when only blocked rows remain.

| Result | Durable action |
| --- | --- |
| Publisher ACK without a return | Mark `PUBLISHED`, record `published_at`. This is not a consumer ACK. |
| Mandatory return, even if followed by an ACK | Keep unpublished, flag routing failure and repair the binding |
| NACK | Keep unpublished; classify the failure before retrying |
| Timeout, connection loss or crash before recording an ACK | Outcome unknown. Recover the claim and retry the same event ID and payload. |

Example: if Milk v11 fails, Milk v12 stays blocked while Bread v20 can
publish. A crash after broker acceptance can still produce a duplicate v11.
Consumers must tolerate duplicates, including late ones after failover.
One hot key is limited by its confirm-and-commit latency. Measure its backlog
and commit-to-projection lag under the single-store, single-product spike.

## 6.9–6.11 Failure isolation and retention

| Condition | Relay behaviour |
| --- | --- |
| Broker unavailable or routing infrastructure broken | Pause affected publishing, alert and reconnect with backoff. Keep retrying without consuming per-event budgets. |
| Transient event-specific rejection | `PUBLISHING` → `FAILED`, retry with exponential backoff and jitter from 100 ms to 30 s |
| Permanent invalid event or 10 exhausted event attempts | `DEAD_LETTER`; retain error and payload. Later versions of the same aggregate remain ineligible until repair. |
| Operator retries a quarantined publication | Restore the original row to `PENDING`; the ordered relay handles it |

`BLOCKED` is derived from an earlier unpublished version. Never skip a poison
event to clear the backlog. The active relay cleans up every **5 minutes** in
batches of **1,000**, deleting only `PUBLISHED` rows whose **publication time**
is more than **24 hours** old.

| Stream | `max-age` | `max-length-bytes` |
| --- | --- | ---: |
| `inventory.stream` | `7D` | 5368709120 (5 GiB) |
| `catalog.stream` | `7D` | 1073741824 (1 GiB) |
| `checkout.stream` | `7D` | 3221225472 (3 GiB) |

RabbitMQ discards old segments as either limit is reached. Seven days is
not guaranteed replay coverage. Monitor disk usage, oldest retained history
and checkpoint lag. Keep unresolved dead letters until they are handled.

## 6.12 Recovery after stream history expires

Detect missing coverage automatically and alert. Operators trigger recovery.
Verify the baseline or checkpoint against the retained history. A numeric
offset gap alone does not prove event loss. `first` means earliest retained.
Never silently advance past unavailable history.

| Private endpoint | Allowed caller | Snapshot rows |
| --- | --- | --- |
| `GET /internal/inventory/snapshot` | Catalog | `store_id`, `product_id`, `available_qty`, stock `version` |
| `GET /internal/products/snapshot` | Inventory | `product_id`, replicated [product fields](../events.md#catalog-events), product `version` |

Use [service credentials and operation allowlists](01-authentication.md#16-authenticate-and-authorize-requests).
Return `items` and an opaque `next_cursor` (`null` on completion). Every page
must describe the same consistent snapshot. Include idle, sold-out and
inactive records. Example Inventory response:

```json
{
  "items": [{"store_id":"s1","product_id":"milk","available_qty":95,"version":150}],
  "next_cursor": null
}
```

1. Pause the affected projector, take its leadership lock and mark the
   projection unhealthy across replicas. Keep browsing metadata available.
2. With a verified complete baseline, use [offline replay](03-catalog-and-cqrs.md#315-offline-projection-rebuild).
   Otherwise record the stream's resume boundary **before** taking the
   authoritative snapshot. Include any event that could overlap the boundary.
3. Load the snapshot into staging. Replay through a recorded catch-up point
   using the same strictly-newer version guard. A delayed outbox event already
   covered by the snapshot cannot regress state.
4. Verify coverage again. If the snapshot expired, paging failed or retention
   overtook the boundary, discard the incomplete build and restart safely.
5. Atomically replace the projection and checkpoint, invalidate affected caches
   and resume consumption. Clear degradation only when caught up and healthy.

Snapshots restore **current state**. They cannot reproduce missed reservation
transitions, refunds or notifications. Reconcile missing business effects
against the owning service's durable records rather than fabricating events.

## 6.13 Consumer idempotency

| Consumer | Durable boundary before ACK |
| --- | --- |
| Catalog stock and Inventory product projectors | Commit newer absolute snapshots, quarantined records and the checkpoint in one transaction |
| Checkout reservation consumer | Deduplicate by event ID and guard the [order transition](05-checkout-and-payments.md#523-reservation-events). Commit the effect or durable saga work together with deduplication and checkpoint progress. |
| Notification queue consumer | Commit the unique delivery job, recognize an existing job, or durably quarantine the input |

Use a separate checkpoint per `(consumer_name, stream_name)`. Read the
`x-stream-offset` header, advance only through fully handled deliveries and
resume at `last_processed_offset + 1`. A duplicate still counts as handled.
Only [state projectors](03-catalog-and-cqrs.md#311313-checkpoints-batching-and-failover)
may coalesce a batch to the latest version per key. Never coalesce business
effects. If PostgreSQL is unavailable, pause consumption without ACK.

## 6.14–6.17 Notification handoff and delivery

The worker owns the `notification` PostgreSQL schema. It has no public HTTP
API. The durable `notification.queue` has exactly these bindings to
`checkout.events`:

| Binding | Template intent |
| --- | --- |
| `order.confirmed` | Confirm the order using its product name, quantity and total |
| `payment.failed` | Report failure; suggest retry only if eligible and still before the original expiry |
| `order.expired` | Explain that the hold expired |
| `order.cancelled` | Report cancellation |
| `refund.initiated` | Identify the affected payment and amount being refunded |
| `refund.completed` | Confirm that payment's refund, without implying cancellation of another successful attempt |

`OrderCreated` goes to the stream only. Checkout publishes business facts,
not rendered messages. Use the [attempt snapshot](05-checkout-and-payments.md#59511-order-payment-and-refund-states)
including `product_name`. No synchronous customer, Catalog or Checkout reads.

| `notification.deliveries` fields | Purpose |
| --- | --- |
| `id`, `event_id`, `user_id`, `channel` | Stable notification UUID; unique `(event_id, user_id, channel)` |
| `order_id`, `aggregate_version`, `payment_attempt_id`, `refund_id` | Order and financial context for suppression; references nullable when inapplicable |
| `notification_type`, `payload`, `status` | Template selection, immutable facts and job state |
| `attempt_count`, `next_retry_at`, `lease_owner`, `lease_expires_at`, `last_error` | Retry and crash recovery |
| `created_at`, `delivered_at`, `superseded_at` | Delivery history |

The consumer validates the envelope and commits the job before ACK. A
separate worker claims due jobs, commits its lease, renders the template and
calls the mock provider using `notification_id = deliveries.id`. The mock
simulates configurable latency and failures and deduplicates successful sends
by that stable ID. A crash after sending but before recording `DELIVERED`
must recover the previous result. Record simulated delivery history, structured
logs and metrics; never send real SMS, email or push notifications.

## 6.18–6.19 Supersession and retry

Serialize suppression decisions per order. In the job-insertion transaction
check both directions: a new event can supersede pending older jobs, or an
older event arriving late may already be obsolete. Compare aggregate versions,
not arrival times. Recheck before sending and before replay.

| Pending job | Newer event | Result |
| --- | --- | --- |
| `PaymentFailed` | `OrderConfirmed`, `OrderExpired` or `OrderCancelled` for this order | `SUPERSEDED` |
| `RefundInitiated` | `RefundCompleted` for the same refund | `SUPERSEDED` |
| `OrderConfirmed` | Refund for an older payment attempt | Preserve both |

Do not retry `SUPERSEDED` jobs or recall already sent messages. Suppression
cannot undo an external call already in flight. Guard completion writes with
the lease token so an expired worker cannot overwrite a newer decision.

Use `PENDING` → `PROCESSING` → `DELIVERED` on success. Retry transient
`FAILED` jobs with jittered exponential backoff (1 s initial, 60 s cap),
**8 total attempts**, **5 s** delivery timeout and **30 s** lease. Permanent
or exhausted failures become `DEAD_LETTER`. These retries run from PostgreSQL;
the RabbitMQ delivery was already acknowledged.

## 6.20–6.21 Dead letters and targeted replay

Each service keeps its own failed records. Consumer failures without an
existing job go to `dead_letter_events`: `id UUID`, nullable `event_id` and
`event_type`, `consumer_name`, nullable `stream_name` and `stream_offset`,
`raw_payload BYTEA`, `error_reason`, `retry_count`, `status`, `created_at`
and `replayed_at`. Retain the original bytes even if decoding fails. Identify
stream failures by consumer, stream and offset. Queue messages have no stream
offset. Commit quarantine before advancing or acknowledging.

| Source | Owner | Targeted action after repair |
| --- | --- | --- |
| `outbox` | Inventory, Catalog, Checkout | Reset the original dead-lettered outbox row; do not bypass ordering |
| `consumer` | Each consuming service | Invoke its local handler with normal validation and deduplication, without republishing or changing the live checkpoint |
| `webhook_dispatch` | Checkout | Reschedule the same mock event and bytes with a fresh signature |
| `webhook_inbox` | Checkout | Use the [unified payment outcome processor](05-checkout-and-payments.md#519521-reconciliation-confirmation-and-compensation) |
| `delivery` | Notification | Recheck eligibility and reschedule the same undelivered, non-superseded job |

Planned Makefile interface, shown for a Catalog consumer failure:

```sh
make dlq-list SERVICE=catalog SOURCE=consumer
make dlq-inspect SERVICE=catalog SOURCE=consumer ID=318da21a-b387-442d-bb94-6997666a4664
make dlq-replay SERVICE=catalog SOURCE=consumer ID=318da21a-b387-442d-bb94-6997666a4664
make dlq-replay-all SERVICE=catalog SOURCE=consumer
```

`ID` identifies the owning source's failed row, not a parsed payload field.
Use the service's own access layer. Claim each record exclusively and process
bulk requests in bounded batches. Preserve the original ID, version, payload
and failure history. Record successful consumer repairs as `REPLAYED`; a
rescheduled job is not a successful delivery until its normal worker confirms
it. Log attempts, outcomes and remaining dead-letter counts.

## 6.22 Selective availability degradation

Inventory publishes an [independent heartbeat](../events.md#inventory-heartbeat)
every **5 seconds** through its own outbox and stream. It must not queue behind
a blocked stock key. Track the oldest unpublished age and report up to **100**
affected `(store_id, product_id, required_version)` entries. `required_version`
is the latest stock version needed to catch up, not just the first failed one.

- After **10 seconds** of unhealthy synchronization, Catalog returns `UNKNOWN`
  for affected keys and omits quantity, even on a Redis hit. Keep metadata,
  prices and reservation attempts available. An idle, healthy SKU stays valid.
- Merge producer reports with locally quarantined projection failures. A
  failure with no identifiable key, a lost heartbeat or an overflow report
  requires broader degradation when the affected set cannot be bounded.
- Share health across replicas. An old heartbeat cannot clear a newer warning.
  Keep the highest required version until a fresh report clears the source
  blockage, local failures are resolved and the projection has caught up.
  Invalidate or refresh stale cache entries before exposing quantities again.

Track blocked keys, oldest unpublished age, publisher confirms, consumer lag,
commit-to-projection lag, delivery retries, dead letters and replay results
in SigNoz. Carry correlation and causation IDs through logs and traces.

## 6.23 Stock adjustments

`StockAdjusted` (`stock.adjusted`) changes availability while a reservation
remains live. Catalog uses the resulting `available_qty`, never a sum of
deltas. Checkout ignores adjustments. Only terminal releases emit
`ReservationReleased`; expiry emits `ReservationExpired`.

| Action | Change in available stock | Outbox records |
| --- | ---: | --- |
| Increase held quantity from 3 to 5 | −2 | One `StockAdjusted` |
| Decrease held quantity from 5 to 3 | +2 | One `StockAdjusted` |
| Move 3 units from S1 to S2 | S1 +3, S2 −3 | Two `StockAdjusted` records with distinct event IDs and stock versions, committed with the transfer |
| Repeat a no-op edit or transfer | 0 | None |

## Acceptance checks

| Scenario | Expected result |
| --- | --- |
| Roll back a stock transaction; separately stop RabbitMQ during a successful one | No orphan event on rollback. Committed changes retain outbox rows through the outage. |
| Kill the active publisher after broker acceptance but before its database commit | Standby retries with the original ID; no second business effect |
| Milk v11 fails while v12 and Bread v20 are pending | Bread advances. Milk v12 waits through retries and quarantine until v11 is repaired and confirmed. |
| Missing route vs. missing notification binding only | Mandatory return catches zero routes; binding checks catch partial routing |
| Kill a projector after commit but before ACK | Successor resumes from the committed checkpoint without regressing state |
| Stream retention overtakes a paused projector | Alert; snapshot plus overlapping events restores idle and changing keys without clearing a healthy projection first |
| Replay a malformed consumer record after fixing its decoder | Only the intended handler runs; no checkpoint rewind or notification fan-out |
| Kill the Notification worker before ACK or after a successful provider call | One job per event, customer and channel; one successful mock delivery per job |
| Delayed failure after confirmation, or older refund after a new success | Suppress the stale failure; retain the independent refund and confirmation |
| One blocked SKU, then more than 100 | Selective `UNKNOWN`, then broader degradation. Restore only after verified catch-up. |
| Decrease or migrate a live hold, then cancel it | Correct stock snapshots; Checkout sees exactly one terminal release |
