# Architecture

This document explains how the Blinkut flash sale backend works and why it is
built this way. To run it, see the [README](README.md). Each section links to the
detailed design in [docs/flows](docs/flows/README.md).

1. [The problem](#1-the-problem)
2. [The parts](#2-the-parts)
3. [What happens when someone buys](#3-what-happens-when-someone-buys)
4. [How overselling is prevented](#4-how-overselling-is-prevented)
5. [Handling the crowd](#5-handling-the-crowd)
6. [Orders and payments](#6-orders-and-payments)
7. [How services tell each other about changes](#7-how-services-tell-each-other-about-changes)
8. [Showing products and stock](#8-showing-products-and-stock)
9. [What happens when something fails](#9-what-happens-when-something-fails)
10. [Which data is exact and which can be late](#10-which-data-is-exact-and-which-can-be-late)
11. [Security](#11-security)
12. [Deployment and monitoring](#12-deployment-and-monitoring)
13. [Main choices and their costs](#13-main-choices-and-their-costs)
14. [Limits, and what breaks first with 10 times the load](#14-limits-and-what-breaks-first-with-10-times-the-load)

![Architecture diagram. The client calls the Gateway through Caddy. The Gateway calls Catalog, Inventory and Checkout, and Checkout calls Inventory. Each service keeps its own data in PostgreSQL. The services exchange events through RabbitMQ. An OpenTelemetry Collector sends logs, metrics and traces to SigNoz Cloud.](docs/architecture/architecture.svg)

## 1. The problem

At 8 PM, 50,000 units of 20 products go on sale across 500 stores. Last year three
things went wrong: 9% more units were sold than existed, checkout stopped working
at 3,000 requests per second, and the stock shown in the app was minutes old.

The hardest moment is many people buying **one product at one store**. All of them
want to change the same number in the database at the same time.

## 2. The parts

| Part | What it does | What it stores |
| --- | --- | --- |
| **Caddy** | Accepts HTTPS and passes requests to the Gateway | Its certificate |
| **Gateway** | Signs customers in, checks login tokens, limits request rates, forwards each request to one service | Users and sessions in PostgreSQL. Sign-in codes, limits and logged-out sessions in Redis. |
| **Catalog** | Lists products, prices and stores, and shows whether something is in stock | Products, stores and a *copy* of the stock count in PostgreSQL. A cache and the list of store locations in Redis. |
| **Inventory** | Holds, sells and returns units. Finds the nearest store with stock. Runs the cart and the waiting room. | The *real* stock count and all holds in PostgreSQL. The waiting room in Redis. It also reads the store locations that Catalog puts there. |
| **Checkout** | Creates orders, takes payments, makes refunds. Contains the mock payment provider. | Orders, payments and received payment results in PostgreSQL |
| **Notification** | Sends order messages through a mock sender | Messages to send in PostgreSQL |
| **RabbitMQ** | Carries events between the services | Recent events |

There is one PostgreSQL server, but each service has its own set of tables and
never reads or writes another service's tables. If Checkout needs something from
Inventory, it calls Inventory. This keeps the rules about stock in one place.

## 3. What happens when someone buys

1. **Browse.** Catalog returns the products and whether they are in stock, using
   its own copy of the stock count. It does not call Inventory.
2. **Hold.** The customer adds 2 units to the cart. Inventory moves 2 units from
   *available* to *reserved* and creates a hold that lasts 5 minutes. There is no
   separate cart: the cart is the list of the customer's current holds.
3. **Check out.** Checkout saves an order and tells Inventory to keep the hold
   for this payment. It then starts the payment and answers `PENDING`. From here
   there are 10 minutes for the payment to finish.
4. **Pay.** The mock provider decides after 1 to 3 seconds and sends a signed
   result to the Gateway, which forwards it to Checkout.
5. **Sell.** Checkout tells Inventory to sell the hold. Inventory moves the 2
   units from *reserved* to *sold*. Only then does the order become `CONFIRMED`.
6. **Tell others.** Inventory's events reach Catalog, which updates the stock it
   shows. Checkout's events reach Notification, which sends the message.

Steps 1 to 5 use direct HTTP calls, because the customer is waiting. Step 6 uses
events, because nobody has to wait for it. If RabbitMQ is down, people can still
buy. ([Reservations](docs/flows/04-inventory-and-reservations.md),
[checkout](docs/flows/05-checkout-and-payments.md))

## 4. How overselling is prevented

Inventory has one database row for each product in each store:

| available | reserved | sold | total |
| ---: | ---: | ---: | ---: |
| 95 | 3 | 2 | 100 |

A unit is always in exactly one of the first three columns. Three things protect
the numbers:

**The check and the change are one statement.** The code never reads the stock
first and subtracts later, because another request could get in between.

```sql
UPDATE inventory.stocks
SET available = available - 2, reserved = reserved + 2, ...
WHERE store_id = 's1' AND product_id = 'milk' AND available >= 2;
```

PostgreSQL lets one request at a time change a row. If two people want the last
unit, the second waits for the first, then checks `available` again, finds 0, and
gets "sold out".

**The database refuses impossible numbers.** The table has rules that no column can
be negative and that `available + reserved + sold = total`. If the code had a
mistake, the change would fail instead of overselling.

**A hold can end only once.** A hold is sold, cancelled or expired. Each of these
first locks the hold and checks that it is still open, so its units cannot be sold
and also returned.

Every second, Inventory looks for holds that have run out of time and returns their
units. A late cleanup does no harm: every request also checks the time itself, so
an expired hold cannot be used even if it has not been cleaned up yet.

### The hardest case: payment arrives as time runs out

A payment can succeed at the same moment as its 10 minutes end. One part of the
system wants to sell the units and another wants to return them.

Both must lock the same hold first, so one of them wins:

- If the sale wins, the hold is sold. The cleanup finds nothing to do.
- If the time limit wins, the units go back on sale. The payment then finds the
  hold closed, and Checkout refunds the customer in full.

Either way, someone who paid gets the units or their money back, and the units are
counted once.

## 5. Handling the crowd

Requests pass through several limits, so that the database gets only as much work
as it can do:

1. **Per customer.** 10 cart and checkout requests per second, with short bursts of
   20. This stops one person or script from taking all the capacity.
2. **Waiting room.** For products marked as flash sale products (10 of the 20 in
   the sample data, and none made by the test setup call), about 200 people per second are let
   through for each product in each store. Others get `429` with their position
   in line and a time to retry. They keep their place if they retry within 10
   seconds. The line is in Redis, so it is the same for every copy of Inventory.
3. **Per service.** Each copy works on a fixed number of requests at once, such as
   100 reservations, with a short queue behind them. Anything beyond that gets
   `429` right away instead of a slow failure.
4. **Separate database connections.** Payments and cleanup have their own
   connections, so a rush of new reservations cannot block them.

The waiting room only decides who may *try*. It does not promise a unit: only the
database statement in section 4 does that.

It runs in Inventory and not in the Gateway because the line is per store, and the
Gateway does not know yet which store will serve the customer
([decision record](docs/adr/0001-waiting-room-runs-in-inventory.md),
[detailed design](docs/flows/07-gateway-and-resilience.md)).

## 6. Orders and payments

A purchase changes data in Checkout, Inventory and the payment provider. No single
database transaction can cover all three, so Checkout does it in steps and saves
its progress after each one:

`order created → hold kept for payment → payment started → payment succeeded → units sold → order confirmed`

If Checkout stops in the middle, another copy reads the last saved step and
continues from there. Each step can safely be repeated: asking Inventory twice to
sell the same hold for the same payment sells it once.

**Pressing the button twice.** Every checkout request has an `Idempotency-Key`
chosen by the client. The same key returns the same order. If the
first request is still running, the second gets `409` and should be sent again after
one second with the same key. The database also allows
one order per hold and one open payment per order, so even two different keys
cannot charge twice.

**Payment results.** The provider signs each result with a shared secret. Checkout
checks the signature and the time, saves the result, answers `200`, and processes it
afterwards. A result that arrives twice is recognised by its ID and ignored. If no
result arrives within 30 seconds, Checkout asks the provider for it.

**When it does not work out:**

| What happened | Result |
| --- | --- |
| Payment declined, hold still valid | Order is `PAYMENT_FAILED`. The customer keeps the units until the 5 minutes end and can try again. |
| Payment declined, hold too old | Units go back on sale. Order is `EXPIRED`. |
| No answer within 10 minutes | Units go back on sale. Order is `EXPIRED`. |
| Payment succeeds after that | Full refund. Order is `REFUNDED`. |

A timeout is never treated as a failed payment, because the money may have been
taken. ([Detailed design](docs/flows/05-checkout-and-payments.md))

## 7. How services tell each other about changes

When Inventory holds units, two things must happen: the database changes, and
Catalog hears about it. If these were separate steps, a crash between them would
leave Catalog wrong for good.

So the event is first saved **in the same database transaction** as the change, in a
table called `outbox_events`. Either both are saved or neither is. A background task
then sends the saved events to RabbitMQ and marks each one as sent once RabbitMQ
confirms it.

**Events can arrive twice.** If the task crashes after sending but before marking,
it sends the event again. Receivers must cope with this:

- Each stock event carries a version number and the resulting count ("95 available,
  version 12"), not a difference ("minus 5"). Catalog ignores a version it already
  has.
- Checkout and Notification remember the event's ID and do its work once.

**Events stay in order.** Events of one product in one store are sent one after the
other. If one fails, the later ones for that product wait, while other products
continue.

**Events can be read again.** RabbitMQ keeps them for up to 7 days, or less if the
storage limit is reached first. Catalog can rebuild its stock copy from them. If
they are already gone, it can ask Inventory for a full copy.

**Messages that cannot be processed** are set aside in a table with the reason, so
they do not block the rest. They can be inspected and retried with
[commands](docs/commands.md#dead-letters).
([Detailed design](docs/flows/06-rabbitmq-outbox-and-notifications.md),
[all events](docs/events.md))

## 8. Showing products and stock

Far more people look at products than buy them. If each view asked Inventory, the
views would compete with the purchases for the same rows. Catalog therefore has its
own copy of the stock count, kept up to date by events. Separating the data that is
read from the data that is changed is known as CQRS.

Catalog reads from Redis first and from its own tables if Redis has no answer.
Cached stock is dropped after 8 to 10 seconds, so a missed update corrects itself.
A cached value is only replaced by one with a higher version number.

The stock shown can be slightly behind. A customer may see "in stock" and still be
told "sold out" when reserving. That is acceptable, because the reservation always
checks the real count. If Catalog knows that its copy is more than 10 seconds
behind, it shows the stock as unknown instead of showing a wrong number.
([Detailed design](docs/flows/03-catalog-and-cqrs.md))

**Nearest store.** Given a location, Inventory looks up stores that deliver there,
nearest first, and holds the units at the first one that has the full quantity. It
moves on to a farther store only when a store is really short of stock, not when
it is busy. ([Detailed design](docs/flows/02-location-and-store-discovery.md))

## 9. What happens when something fails

| What fails | What customers notice | What the system does |
| --- | --- | --- |
| Inventory is slow or down | Browsing works, but if Inventory is down for over 10 seconds stock is shown as "unknown". Reserving gives an error quickly. | The Gateway stops calling it for 5 seconds after repeated failures, then tries again. |
| RabbitMQ is down | Buying works. Shown stock becomes "unknown". Messages arrive late. | Events wait in the database and are sent when it returns. |
| Redis is down | Browsing a known store works, more slowly. Signing in, finding nearby stores, the cart, checkout and order status do not. | Payments that already started still finish. |
| Checkout stops during a payment | The order stays `PENDING` a little longer | Another copy continues from the last saved step. |
| The Catalog copy reading stock events stops | Nothing, or stock a few seconds older | The other copy takes over from the last saved position. |
| PostgreSQL is down | Most requests fail | Nothing is lost. Services reconnect when it returns. |
| The whole server is down | Everything is down | It restarts with its data. There is no second server. |

`make drill` runs a sale while Redis, RabbitMQ and one copy of each service are
stopped in turn, and then checks that no unit was oversold or lost.

## 10. Which data is exact and which can be late

| Data | Guarantee |
| --- | --- |
| Units available, held and sold | Exact at every moment. Changes to one product in one store happen one at a time. |
| Order and payment status in Checkout | Exact for what Checkout knows. It can be a few steps behind the payment provider. |
| An order compared with its hold | Can differ for a short time during a purchase. Checkout keeps retrying until they agree. |
| Stock shown in Catalog | Late by the time an event takes to arrive, meant to be a few seconds at most |
| Price used by Inventory | A copy from Catalog. The price is fixed when the units are held and does not change afterwards. |
| Notifications | Late is fine. Each is sent once by the mock sender. |

In short: the stock count and the orders are exact, and what is only displayed can be
late.

## 11. Security

- Only Caddy is reachable from the internet. PostgreSQL, Redis, RabbitMQ and the
  other services are on private networks.
- Customers sign in with a phone number and a one-time code. They get a login token
  that is valid for 15 minutes and a session they can end. Inventory and Checkout
  check the token again themselves.
- A customer can see only their own cart and orders. Asking for someone else's gives
  the same `404` as one that does not exist.
- Services prove who they are to each other with separate secrets, and each internal
  call lists who may use it.
- Payment results must have a valid signature that is less than 5 minutes old.
- Logs are tested to contain no codes, tokens, secrets or phone numbers.

The test setup call and the fixed sign-in code exist for the evaluation. Both are
off by default. ([Detailed design](docs/flows/01-authentication.md))

## 12. Deployment and monitoring

Everything runs on one server with Docker Swarm, which restarts containers that stop
and replaces them one at a time during an update. Gateway, Catalog, Inventory and
Checkout run two copies each. For work that must have one worker, such as sending
events in order, the copies agree through a database lock on which one does it. The
other takes over if it stops.

Every request gets an ID, or keeps the one the client sends in `X-Correlation-ID`. It
is passed from service to service and through events, and is written in the logs of
that work. A client that sends the same ID when holding units and when checking out
can have the whole purchase found with one search.

If monitoring is turned on, an OpenTelemetry Collector sends logs, metrics and traces
to SigNoz Cloud, which has the dashboards and alerts. It sends all metrics and errors,
but only a sample of ordinary logs and traces, to limit the volume. An AI client can connect to
SigNoz with read-only access and answer questions such as "why did checkout errors
rise at 20:03?" from the recorded data.
([Deployment](docs/flows/09-deployment-and-infrastructure.md),
[monitoring](docs/flows/08-observability-and-ai-ops.md), [runbook](docs/runbook.md))

## 13. Main choices and their costs

| Choice | Why | Cost |
| --- | --- | --- |
| Count stock in PostgreSQL, not Redis | The count, the hold and the event are saved together or not at all. Redis can lose its last changes in a crash. | One product in one store is limited by how fast PostgreSQL can change one row. |
| RabbitMQ, not Kafka | Its streams can be read again, which rebuilding needs, and its normal queues suit notifications. It is one program and needs little memory. | Kafka spreads one topic over many machines more easily. Here each stream has one reader at a time per service. |
| Hold units when they are added to the cart | Nobody loses an item while paying | Units can be held for 5 minutes by people who do not buy. |
| Direct calls for buying, events for the rest | The customer gets a definite answer | Buying needs Inventory to be up. |
| One database server, separate tables per service | Simple to run, and services can be moved to their own servers later | They share the same CPU and disk. |
| One server | Enough for this evaluation, and cheap | If it fails, everything is down until it is back. |

## 14. Limits, and what breaks first with 10 times the load

These are expectations from the design. The load test on the real server will show
which limit is reached first, and its results belong in `docs/results/`.

**One very popular product in one store.** Every buyer changes the same row, one
after the other, so its speed has a ceiling that more servers do not raise. For
flash sale products the waiting room limits how many try at once; for others, the
limits per service do. With 10 times the buyers, more people wait or get `429`, but
the stock stays correct. To go faster, the row could be split into
several smaller counts. That makes the last few units harder to sell, so it is not
done here.

**The sale as a whole.** The single PostgreSQL server is expected to be the first to
run out, because every service writes to it and it shares two CPUs with everything
else. The next steps, in order:

1. Move PostgreSQL to its own, larger server.
2. Give Inventory and Checkout separate database servers. They already use separate
   tables, so the code stays the same.
3. Run more copies of the services on more servers.
4. Split stock events over several streams, by store, so that more than one reader
   can work at the same time.

**Not included:** a second server to take over, automatic deployment, automatic
undo of a bad release, and real payment, SMS or push providers.
