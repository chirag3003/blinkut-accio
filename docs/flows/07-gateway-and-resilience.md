# Flow 07 — API Gateway, rate limiting, waiting room and resilience

[All flows](README.md) · **Design finalized** · Implemented

The Gateway limits how often a caller can make requests. A shared waiting
room controls how many buyers reach a hot stock row. Local concurrency limits
bound the work each replica accepts when dependencies slow down. Only
[Inventory's PostgreSQL transaction](04-inventory-and-reservations.md#request-sequence)
can reserve stock. Admission creates no hold, order or business event.

The limits below are configurable starting values. Tune them with deployed
[Locust results](10-load-testing-and-evaluation.md), including contention on **one product at one store**.

![Flow 07 API Gateway, waiting room and resilience architecture showing ordered reserve gates across Gateway and Inventory, distinct 429 and 503 refusals, circuit breaker states, Redis outage behaviour, and isolated PostgreSQL pools.](../architecture/07-gateway-and-resilience.svg)

## 7.1–7.2 Route limits

Start correlation and tracing at ingress. Select controls by route; there is
no global IP gate. Use Redis Lua token buckets shared by Gateway replicas:
atomically refill from elapsed time up to the burst cap, consume one token
if available and calculate the wait otherwise. Expire idle state only after
the bucket could have refilled.

| Route | Key | Initial policy |
| --- | --- | --- |
| Cart including reserve, and checkout initiation | Verified JWT `sub` | Shared 10 requests/s, burst 20 |
| `GET /api/orders/:id` | Verified JWT `sub` | Independent 2 requests/s, burst 5 |
| Public catalog reads | Client IP | 2,000 requests/s, burst 4,000 |
| OTP | Phone, IP and challenge as applicable | [Flow 01](01-authentication.md): 5 requests per phone and 30 per IP per 15 minutes, 30 s resend delay, 3 failed verifications per challenge |
| `POST /api/payments/webhook` | No customer or IP bucket | Signed delivery with dedicated capacity (§7.10) |
| `POST /api/eval/setup` | No IP bucket | [Evaluation mode only](01-authentication.md#18-evaluation-setup) |

Verify JWT and revocation **before** using `sub`. Multiple sessions share
the user's budget; different buyers behind one IP do not. Derive client IP
from the connection or a trusted proxy, never arbitrary forwarding headers.
Return `X-RateLimit-Limit`, `X-RateLimit-Remaining` and `X-RateLimit-Reset`
for limited routes. Every `429` includes `Retry-After` in whole seconds.

| HTTP | Code | Client action |
| --- | --- | --- |
| `429` | `RATE_LIMIT_EXCEEDED` | Wait for the caller's budget to refill. |
| `429` | `WAITING_ROOM` | Retry the same reservation to retain position. |
| `429` | `SERVICE_OVERLOADED` | Capacity exhausted; retry after 1 s. No queue position is implied. |
| `503` | `WAITING_ROOM_UNAVAILABLE` | Admission unavailable; retry after 5 s. |
| `503` | `SERVICE_UNAVAILABLE` | Required dependency unavailable and no safe fallback. |

## 7.3–7.4 Flash-sale admission

Use the existing endpoint. No join endpoint, admission token or open HTTP
connection is required. A buyer sends:

```http
POST /api/cart/reserve
Authorization: Bearer <jwt>
Content-Type: application/json

{"store_id":"s1","product_id":"milk","qty":1}
```

1. Gateway authenticates, applies the user bucket and forwards once subject
   to local capacity and the reservation breaker. Inventory verifies ownership
   and checks retained idempotency results before attempting a new hold.
2. Use the explicit store or resolve the next eligible candidate according to
   [Flow 02](02-location-and-store-discovery.md#24-reserve-the-requested-quantity).
   Apply the shared admission check for a new flash-sale hold **after** the
   candidate is known and **before** taking stock locks. Never wait in Redis
   while holding a stock transaction. Do not enforce the same admission twice.
3. If capacity is available and nobody is waiting, proceed immediately.
   Otherwise join or resume the `(store_id, product_id)` queue. Only the
   oldest positions covered by available admission capacity may proceed.
   New arrivals cannot bypass the backlog. Consume capacity atomically across
   replicas. Configure the per-pair admission rate from contention tests.
4. If queued, return immediately. Position is a one-based snapshot, not an
   inventory guarantee. Retry with the same identity, body and optional key.
   A queued response does not consume that idempotency key.

```http
HTTP/1.1 429 Too Many Requests
Retry-After: 1
Content-Type: application/json

{"code":"WAITING_ROOM","message":"You are currently in the waiting room.","position":145,"retry_after":1}
```

5. On admission, run [Flow 04](04-inventory-and-reservations.md), including
   transactional rechecks for concurrent retries. A committed hold returns
   `200` with `reservation_id`. Insufficient stock returns `409` when no
   allowed candidate can supply the full quantity. Only a confirmed shortage
   permits trying a farther candidate, never congestion or a timeout.
   An explicit store never reroutes.

Browsing, checkout of existing holds, payment processing and expiry bypass
the waiting room. FIFO governs admission eligibility, not transaction commit
order. A queued buyer owns no units.

## 7.5 Abandoned positions

Create queue state lazily. Use an unambiguous encoding of the opaque store
and product IDs; these keys illustrate `s1` and `milk`.

| Redis sorted set | Member | Score |
| --- | --- | --- |
| `waiting:s1:milk:queue` | Verified user ID | Monotonic arrival sequence for this pair |
| `waiting:s1:milk:expiry` | Same user ID | Inactivity deadline |

In one bounded Lua operation per join or retry:

1. Remove up to **100** expired members from both sets. Check the caller's
   deadline independently, even if the cleanup batch did not reach it.
2. Assign a new sequence only for a new or expired membership. A valid
   retry refreshes the deadline to **10 s** from now without moving the user.
   Two devices cannot acquire two places for the same user and pair.
3. Check rank and admission capacity. Expired entries cannot claim capacity.
   Remove admitted members from both sets; otherwise return the position and
   `Retry-After: 1`. Keep cleanup bounded even after mass abandonment.
4. Refresh the **60 s** idle TTL on the queue, expiry and sequence keys
   together. Never reset the sequence while live positions remain.

Keep the inactivity TTL comfortably above the instructed retry interval.
It is independent of the **five-minute** PostgreSQL reservation TTL.

## 7.6 Bounded waiting and load shedding

Use separate local semaphores and bounded waiter counts per operation group.
When active slots are full, accept only the configured number of waiters.
Reject excess immediately; release cancelled or expired waiters promptly.
Include pool acquisition in the same wait budget rather than starting a
second full wait. Do not hold a database connection while queued.

| Operation per replica | In flight | Waiting | Maximum wait |
| --- | ---: | ---: | ---: |
| Inventory reservations | 100 | 200 | 200 ms |
| Cart reads | 200 | 200 | 100 ms |
| Cart edits and cancellations | 100 | 100 | 200 ms |
| Checkout initiation | 50 | 100 | 200 ms |
| Catalog reads | 500 | 500 | 100 ms |
| Order status reads | 200 | 200 | 100 ms |
| Payment webhooks | 100 | 100 | 200 ms |

If the queue is full or the wait budget expires before execution, return
`429 SERVICE_OVERLOADED` with `Retry-After: 1`. An ambiguous timeout after
dispatch is not a pre-execution rejection.

The Gateway and the owning service apply the same limits. Groups that share
a downstream service together stay below the Gateway's **512** connections to
it, so slow cart reads leave room for reservations. A request that still finds
no free connection was not sent and gets the same `429`.

### 7.6.1 Dedicated PostgreSQL pools

Partition the connection budget by workload so a reservation flood cannot
consume every connection needed for payment completion or stock release.

| Service | Pool boundaries |
| --- | --- |
| Gateway | Authentication |
| Inventory | Customer operations; critical payment transitions, confirmation and release; background expiry and outbox work |
| Checkout | Customer operations; payments and webhooks; background reconciliation, refunds and outbox work |
| Catalog | Customer reads; background projections |
| Notification | Consumer ingestion; delivery workers |

For example, split 50 Inventory connections into 35 customer, 10 critical
and 5 background. Size the sum of all pool maxima across all replicas,
dedicated [relay connections](06-rabbitmq-outbox-and-notifications.md) and
operational headroom against PostgreSQL's connection limit. Align admission
with the actual pool sizes. Separate pools cannot eliminate stock-row locks.

## 7.7 Circuit breakers

Maintain GoBreaker v2 state locally per calling replica and downstream
operation group. Gateway separates reservations, cart reads, checkout
initiation, order reads, webhooks and Catalog reads. Checkout separates
Inventory binding, confirmation and release. Do not create a breaker per SKU
or share one across all operations on a service.

### 7.7.1 Outcome classification

| Classification | Examples |
| --- | --- |
| Success | Valid `2xx`, expected business `404` and `409` including sold out |
| Failure | Downstream `5xx`, downstream deadline, DNS or connection failure, invalid downstream response |
| Excluded | `400`, `401`, `403`, `422`, `429`, caller cancellation, local admission rejection |

Use `IsExcluded` and `IsSuccessful` to classify the upstream result without
changing the HTTP response. Count overload separately. Compute the failure
ratio as failures divided by completed successes plus failures; exclude
in-flight calls and excluded outcomes.

### 7.7.2 Opening and recovery

- **Closed:** use a 10 s rolling window with 1 s buckets. Open after **10
  consecutive failures** or **at least 50% failures across 20 or more counted
  outcomes**. Either condition suffices.
- **Open:** fail fast for **5 s**. Use a safe fallback where available;
  otherwise return `503`. A pending saga keeps its state and schedules
  recovery. Do not mark an order failed or refund on breaker state alone.
- **Half-open:** allow three real requests as probes. Three successes close
  the circuit. Any counted failure immediately reopens it for 5 s. Excluded
  results do not settle a probe; allow replacements. Reject excess probes
  without calling the dependency.

Record each state transition in structured logs and metrics, identified by
caller, dependency and operation group.

## 7.8 Retry ownership

The Gateway makes **one downstream attempt**, including for reads. Respect
`Retry-After`. Avoid multiplying retries across layers.

| Operation | Owner and rule |
| --- | --- |
| Browsing and polling | Client retries; Catalog uses [eligible cached data](03-catalog-and-cqrs.md). |
| Reservation | Client repeats the request and any original key. After a terminal hold, an unkeyed request can create a new hold. |
| Checkout | Client reuses the same key for an uncertain request. A deliberate new payment attempt follows [Flow 05](05-checkout-and-payments.md). |
| Inventory payment commands and refunds | Durable Checkout saga retries the same operation and reconciles ambiguous outcomes. |
| Webhook delivery | Provider resends the same event ID and bytes with a fresh delivery signature. |
| Database deadlock | Owning service retries the whole rolled-back transaction. |
| Event delivery | [Flow 06](06-rabbitmq-outbox-and-notifications.md) relay and consumers own their respective retries. |

## 7.9 Redis failure and recovery

| Affected dependency | Behaviour |
| --- | --- |
| Public Catalog IP buckets | Fall back to bounded, per-replica in-memory buckets: 200 requests/s per IP, burst 400. Wait at most 200 ms for Redis first. Evict inactive entries and resume distributed limiting on recovery. Aggregate allowance varies with replica count. |
| Catalog cache or GEO index | Bound store-specific PostgreSQL reads. Location-dependent operations return `503` until discovery is trustworthy. |
| OTP or session revocation | Fail closed with `503`. After state loss, [rebuild revocations](01-authentication.md#17-revoke-sessions) before protected traffic resumes. Guest reads bypass session checks. |
| Waiting room only | Suspend new flash-sale admissions with `503 WAITING_ROOM_UNAVAILABLE` and `Retry-After: 5`. No per-replica replacement queues. |

On recovery, retain surviving, unexpired positions. If state was lost,
buyers rejoin on retry; never trust client-supplied ranks. Resume controlled
admission. A full outage can reject protected requests at the earlier
revocation check. Existing PostgreSQL holds retain their deadlines; expiry,
in-progress sagas, payment callbacks, confirmation and release can continue.

## 7.10 Payment webhook protection

`POST /api/payments/webhook` bypasses JWT, IP buckets, Redis and waiting
rooms. Gateway checks structure before forwarding through dedicated capacity:

1. Enforce **16 KiB** maximum body (`413`) and `application/json` (`415`).
2. Require a well-formed `X-Signature: t=<unix_seconds>,v1=<hex_digest>`
   with delivery time within ±5 minutes (`401` otherwise). Do not decode
   and reserialize the body or treat header syntax as authentication.
3. Forward the original bytes and signature once. Only Checkout holds the
   verification secret and [verifies HMAC before JSON decoding](05-checkout-and-payments.md#516518-signed-webhook-and-transactional-inbox).
4. Return `400` for invalid payloads, `401` for failed verification,
   `429` with `Retry-After` on overload and `503` if durable acceptance is
   uncertain. Return `200` only after inbox commit or recognition of an
   already accepted event. Acknowledgement does not imply payment fulfilment.

## Acceptance tests

| Scenario | Expected result |
| --- | --- |
| Buyers share an evaluator IP; one user alternates replicas and devices | Per-user budgets hold across replicas; polling and other buyers are independent. |
| Many buyers contend for one last unit | One committed hold; others queue or see confirmed shortage. A different pair can admit independently. |
| Retry on another replica, abandon over 100 places, return after expiry | Live retries preserve rank; cleanup stays bounded; expired users rejoin at the back. |
| Nearest candidate congested | `429` with position and retry delay; no farther-store mutation or false `409`. |
| Saturate reservation slots and the customer pool | Waiters stay bounded; excess gets `429`; confirmation, expiry and guest reads retain capacity. |
| 100 successes, 8,900 sold out, 900 overloaded, 100 failures interleaved without a failure streak | Failure ratio is 100/9,100; the breaker stays closed. |
| Trip each opening condition separately | No upstream calls during cooldown; one failed probe reopens; three successful probes restore traffic. |
| Lose a response after a commit | Gateway sends once; keyed retry recovers the committed result without a second business effect. |
| Lose Redis during a sale | Bounded explicit-store browsing continues; protected traffic fails closed; payment processing and expiry continue. |
| Oversized, malformed, forged and duplicate webhook deliveries | Structural failures stop at Gateway; Checkout rejects forged signatures; accepted duplicates produce one inbox effect. |
