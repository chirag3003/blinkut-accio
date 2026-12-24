# Blinkut backend

One Go module, four Fiber v3 HTTP services and a notification worker.
The HTTP entry points currently expose `GET /healthz` only. The notification
worker is a placeholder that logs and exits.

| Service | Default port |
| --- | --- |
| gateway | 8080 |
| inventory | 8081 |
| checkout | 8082 |
| catalog | 8083 |

## Local development

Use Go 1.26 and Make. The health endpoints run without external dependencies.

```sh
make build                    # build all five binaries in bin/
make run SERVICE=gateway      # defaults to gateway
curl localhost:8080/healthz   # from another terminal
```

Set `HTTP_ADDR` to override a service's bind address. `make up` and `make down`
manage PostgreSQL, Redis and RabbitMQ via Docker Compose. Copy `.env.example`
to `.env` to override the local defaults.

## Database

Inventory, checkout and catalog each own a PostgreSQL schema. Each service's
`db/` contains Goose migrations, `queries.sql` and generated pgx/v5 code.
Run `make generate` with sqlc installed (tested with v1.31.1).

Use a separate Goose version table for each schema. For example, from the
repository root with `DATABASE_URL` set:

```sh
goose -dir services/inventory/db/migrations -table inventory_versions postgres "$DATABASE_URL" up
```

## Container image

The root Dockerfile builds one service at a time:

```sh
docker build --build-arg SERVICE=inventory -t blinkut-inventory .
```
