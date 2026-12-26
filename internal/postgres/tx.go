package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	LockNotAvailable = "55P03"
	deadlockDetected = "40P01"
	maxTxAttempts    = 3
)

// WithTx commits if fn returns nil and rolls back otherwise. A deadlock rolls
// back and runs fn again, so fn must reset anything it returns to its caller.
func WithTx(ctx context.Context, pool *pgxpool.Pool, fn func(pgx.Tx) error) error {
	var err error
	for range maxTxAttempts {
		if err = pgx.BeginFunc(ctx, pool, fn); !IsError(err, deadlockDetected) {
			return err
		}
	}
	return err
}

// IsError reports whether PostgreSQL answered with this SQLSTATE.
func IsError(err error, code string) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == code
}
