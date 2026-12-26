package main

import (
	"context"

	"blinkut/internal/postgres"
	inventorydb "blinkut/services/inventory/db/generated"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// withTx is postgres.WithTx for this service's queries.
//
// Lock order: idempotency key, reservations by id, stocks by
// (store_id, product_id).
func withTx(ctx context.Context, pool *pgxpool.Pool, fn func(*inventorydb.Queries) error) error {
	return postgres.WithTx(ctx, pool, func(tx pgx.Tx) error { return fn(inventorydb.New(tx)) })
}
