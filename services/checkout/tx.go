package main

import (
	"context"

	"blinkut/internal/postgres"
	checkoutdb "blinkut/services/checkout/db/generated"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// withTx is postgres.WithTx for this service's queries.
//
// Lock order: idempotency key advisory lock -> reservation advisory lock ->
// orders -> payment_attempts -> sagas -> idempotency_keys.
func withTx(ctx context.Context, pool *pgxpool.Pool, fn func(*checkoutdb.Queries) error) error {
	return postgres.WithTx(ctx, pool, func(tx pgx.Tx) error { return fn(checkoutdb.New(tx)) })
}
