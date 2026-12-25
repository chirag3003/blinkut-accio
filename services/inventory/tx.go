package main

import (
	"context"
	"errors"

	inventorydb "blinkut/services/inventory/db/generated"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const maxTxAttempts = 3

// withTx commits if fn returns nil and rolls back otherwise. A deadlock rolls
// back and runs fn again, so fn must reset anything it returns to its caller.
//
// Lock order: idempotency key, reservations by id, stocks by
// (store_id, product_id). Evaluation seeding locks the stock row first to
// freeze it, and relies on the deadlock retry.
func withTx(ctx context.Context, pool *pgxpool.Pool, fn func(*inventorydb.Queries) error) error {
	var err error
	for range maxTxAttempts {
		if err = tryTx(ctx, pool, fn); !isPgError(err, "40P01") {
			return err
		}
	}
	return err
}

func tryTx(ctx context.Context, pool *pgxpool.Pool, fn func(*inventorydb.Queries) error) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := fn(inventorydb.New(tx)); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func isPgError(err error, code string) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == code
}
