# Blinkut: flash sale backend

Blinkut is a grocery delivery company with 500 small warehouses, called dark
stores. At 8 PM it puts 50,000 units of 20 popular products on sale, and a large
number of people try to buy them at the same moment.

This repository is the backend for that sale. It has to:

- never sell more units than a store has;
- charge a customer once, even if they press the button twice or the network fails;
- show stock that is at most a few seconds old;
- keep the product pages working when another part is slow or down.

[ARCHITECTURE.md](ARCHITECTURE.md) explains how it does this and why it is built
this way.

![Architecture diagram. The client calls the Gateway through Caddy. The Gateway calls Catalog, Inventory and Checkout, and Checkout calls Inventory. Each service keeps its own data in PostgreSQL. The services exchange events through RabbitMQ. An OpenTelemetry Collector sends logs, metrics and traces to SigNoz Cloud.](docs/architecture/architecture.svg)

## What is in it

Five programs written in Go, each with one job:

| Service | Port | Job |
| --- | ---: | --- |
| `gateway` | 8080 | The only one clients can reach. Signs customers in, limits how often they can call, and passes requests on. |
| `catalog` | 8083 | Products, prices, categories, and the stock shown to customers. |
| `inventory` | 8081 | The real stock count. Holds units for a customer, sells them or puts them back. Also the cart and the waiting room. |
| `checkout` | 8082 | Orders, payments and refunds. Contains a mock payment provider. |
| `notification` | none | Tells the customer what happened to their order, through a mock sender. |

They use PostgreSQL for all lasting data, Redis for short-lived data, and
RabbitMQ to send events to each other.

## Run it on your machine

You need Go 1.26, Make, Bash, OpenSSL, and Docker with Compose v2. The example
purchase also uses `curl` and `jq`.

1. Create your settings file and a key for signing login tokens. Git ignores both.

   ```sh
   cp .env.example .env
   openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out jwt-signing.pem
   ```

2. Add these lines to the end of `.env`. The first allows the test setup call used
   below. The second makes every mock payment succeed; without it, about 10% are
   declined on purpose.

   ```sh
   EVAL_ENABLED=true
   MOCK_PAYMENT_PROFILE=success
   ```

3. Load the settings. Do this in every terminal you use.

   ```sh
   set -a; . ./.env; set +a
   ```

4. Start PostgreSQL, Redis and RabbitMQ, create the tables, build the programs
   and add the sale's stores, products and stock.

   ```sh
   make up
   make migrate
   make build
   make seed
   ```

5. Start each service in its own terminal.

   ```sh
   bin/catalog
   bin/inventory
   bin/checkout
   bin/gateway
   bin/notification
   ```

6. Check that it answers. You should see `200 OK`.

   ```sh
   curl -i http://localhost:8080/healthz/catalog
   ```

Stop the services with `Ctrl+C` and the rest with `make down`. Your data is kept.

## Buy something

The first call creates a store with 10 units of one product and a test customer.
It is for testing only and is off unless `EVAL_ENABLED=true`.

```sh
API=http://localhost:8080
JSON='Content-Type: application/json'

TOKEN=$(curl -s $API/api/eval/setup -H "$JSON" \
  -d '{"store_id":"demo-store","product_id":"demo-milk","stock":10,"users":1}' \
  | jq -r '.users[0].token')

# Hold 2 units for five minutes.
RESERVATION=$(curl -s $API/api/cart/reserve -H "$JSON" -H "Authorization: Bearer $TOKEN" \
  -d '{"store_id":"demo-store","product_id":"demo-milk","qty":2}' | jq -r .reservation_id)

# Place the order. Run it twice: you get the same order, not a second one.
ORDER=$(curl -s $API/api/checkout -H "$JSON" -H "Authorization: Bearer $TOKEN" \
  -H 'Idempotency-Key: my-first-order' \
  -d "{\"reservation_id\":\"$RESERVATION\"}" | jq -r .id)

# The mock payment takes 1 to 3 seconds. The status goes from PENDING to CONFIRMED.
sleep 5
curl -s $API/api/orders/$ORDER -H "Authorization: Bearer $TOKEN" | jq
```

## The API

| Call | What it does |
| --- | --- |
| `GET /api/stores/:storeId/products` | Products of one store and whether they are in stock |
| `GET /api/products?lat=&lng=` | Products from the stores near a place |
| `POST /api/cart/reserve` | Hold units. `409` means sold out. `429` means wait and try again after the time in `Retry-After`. |
| `POST /api/checkout` | Place the order for a hold. Needs an `Idempotency-Key` header. |
| `GET /api/orders/:id` | Order status |
| `POST /api/payments/webhook` | Where the payment provider reports a result. The body must be signed. |

All calls, including sign-in and cart changes, are in
[docs/openapi.yaml](docs/openapi.yaml). The deployed server shows them at `/docs`,
where you can also try them. All events between services are in
[docs/events.md](docs/events.md).

`GET /healthz` says that a service is running. `GET /readyz` says that it can also
reach what it needs. The public proxy does not serve `/readyz`.

## Tests

```sh
make test        # everything except the drill; starts its own containers
make drill       # a sale while Redis, RabbitMQ and one copy of each service go down in turn
make load-local  # the load test scripts against a small local system (also needs uv)
make lint        # formatting and static checks
```

The tests need Docker, but no `.env` file and no running services.
[docs/test-coverage.md](docs/test-coverage.md) lists which test covers which
requirement. The load test is described in
[tests/load/README.md](tests/load/README.md).

## Deploy

One Linux server with Docker is enough. After the settings and secrets are in
place, one command builds and starts everything, and the same command installs a
newer version later:

```sh
make bootstrap
```

The [runbook](docs/runbook.md) has every step, from an empty server to load tests
and monitoring.

## What has been tested where

| Area | Tested on a local machine | Not yet shown on a real server |
| --- | --- | --- |
| Buying, stock and payments | All automated tests and the drill | A purchase over the public address |
| Deployment | The full setup in a throwaway Docker environment, including backup and restore | A run on EC2 with a public domain and certificate |
| Monitoring | Data collection, dashboards and alert rules | SigNoz Cloud, a real alert email, questions through an AI client |
| Load test | The scripts and the stock check, at a small size | Requests per second, response times and error rate under full load |

Automatic deployment and automatic undo of a bad release were not built.

## Where to find things

| Folder or file | Contents |
| --- | --- |
| [ARCHITECTURE.md](ARCHITECTURE.md) | How the system works and the reasons for the main choices |
| `services/` | The five services. Each has its own database tables in `db/migrations`. |
| `internal/` | Code the services share, such as event sending and login checks |
| `cmd/` | Commands for adding stock, changing products and checking the stock count |
| `deploy/` | Server setup, scripts, dashboards and alerts |
| `tests/` | End-to-end tests and the load test |
| [docs/flows/](docs/flows/README.md) | The detailed design of each feature |
| [docs/configuration.md](docs/configuration.md) | Every setting and its default |
| [docs/commands.md](docs/commands.md) | Adding stock, retrying failed messages, rebuilding the stock copy |
| [docs/runbook.md](docs/runbook.md) | Deploying and running the server |
| [GLOSSARY.md](GLOSSARY.md) | What the words used in this project mean |
| [docs/brief.md](docs/brief.md) | The assignment |
