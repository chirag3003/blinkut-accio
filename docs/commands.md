# Data and repair commands

[Project overview](../README.md) · [Settings](configuration.md)

For a local system. On the server, use the `make prod-*` commands in the
[runbook](runbook.md).

## Operator commands

Run from the repository root with `DATABASE_URL` exported:

```sh
make seed
make restock ARGS='-store store-001 -product product-01 -qty 50'
make update-product ARGS='-product product-01 -price 2800'
```

- `seed` creates 500 stores, 10 localities, 5 categories, 20 products (10
  flash), and 50,000 opening units. Re-running it creates only missing rows.
  Override scale with `-stores`, `-products`, `-units`, and `-radius`.
- `restock` adds units to an existing stock row and records `StockReplenished`
  in the outbox.
- `update-product` updates only the flags provided (`-name`, `-brand`, `-image`,
  `-description`, `-pack-size`, `-unit`, `-price`, `-mrp`, `-flash`, `-active`)
  and records `ProductUpdated` when a replicated field changes.

## Dead letters

Export `DATABASE_URL` and run `make migrate` first:

```sh
make dlq-list SERVICE=catalog SOURCE=consumer
make dlq-inspect SERVICE=catalog SOURCE=consumer ID=<row-id>
make dlq-replay SERVICE=catalog SOURCE=consumer ID=<row-id>
make dlq-replay-all SERVICE=catalog SOURCE=consumer
```

| `SERVICE` | `SOURCE` |
| --- | --- |
| `catalog`, `inventory` | `outbox`, `consumer` |
| `checkout` | `outbox`, `consumer`, `webhook_dispatch`, `webhook_inbox` |
| `notification` | `consumer`, `delivery` |

## Projection rebuild and recovery

Export `DATABASE_URL` and `RABBITMQ_URL`, and run `make migrate` first.
Recovery also requires the peer service URL and `INTERNAL_SECRET_<SERVICE>`.

```sh
make projection-rebuild SERVICE=catalog    # replay inventory.stream from the start
make projection-recover SERVICE=catalog    # snapshot from Inventory
make projection-recover SERVICE=inventory  # snapshot from Catalog
```

Use rebuild while the stream retains its first event. Use recover if history was
lost or trimmed. While recovering, Catalog serves stock as `UNKNOWN` while
products, prices, and reservations stay available.
