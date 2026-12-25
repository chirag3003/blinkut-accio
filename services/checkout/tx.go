package main

import (
	"context"
	"errors"
	"time"

	checkoutdb "blinkut/services/checkout/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

const maxTxAttempts = 3

// withTx commits if fn returns nil and rolls back otherwise. A deadlock rolls
// back and runs fn again, so fn must reset anything it returns to its caller.
//
// Lock order: idempotency key advisory lock -> reservation advisory lock ->
// orders -> payment_attempts -> sagas -> idempotency_keys.
func withTx(ctx context.Context, pool *pgxpool.Pool, fn func(*checkoutdb.Queries) error) error {
	var err error
	for range maxTxAttempts {
		if err = tryTx(ctx, pool, fn); !isPgError(err, "40P01") {
			return err
		}
	}
	return err
}

func tryTx(ctx context.Context, pool *pgxpool.Pool, fn func(*checkoutdb.Queries) error) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := fn(checkoutdb.New(tx)); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func isPgError(err error, code string) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == code
}

func pgUUID(id uuid.UUID) pgtype.UUID {
	return pgtype.UUID{Bytes: id, Valid: true}
}

func pgText(s string) pgtype.Text {
	return pgtype.Text{String: s, Valid: true}
}

func pgInt8(v int64) pgtype.Int8 {
	return pgtype.Int8{Int64: v, Valid: true}
}

func pgTimestamptz(t time.Time) pgtype.Timestamptz {
	return pgtype.Timestamptz{Time: t.UTC(), Valid: true}
}
