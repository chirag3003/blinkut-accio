package postgres

import (
	"context"
	"errors"

	"blinkut/internal/resilience"

	"github.com/jackc/pgx/v5/pgxpool"
)

func Open(ctx context.Context, url string, max int32) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, errors.New("invalid DATABASE_URL")
	}
	cfg.MaxConns = max
	// An admitted request waits for a connection within its admission budget.
	cfg.ConnConfig.Tracer = resilience.PoolTracer{}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, errors.New("cannot create PostgreSQL pool")
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, errors.New("cannot connect using DATABASE_URL")
	}
	return pool, nil
}
