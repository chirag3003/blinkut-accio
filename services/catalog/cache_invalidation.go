package main

import (
	"context"
	"time"

	"blinkut/internal/telemetry"
	catalogdb "blinkut/services/catalog/db/generated"

	"github.com/jackc/pgx/v5/pgxpool"
)

// runInvalidations applies committed product and category changes to the
// cache. A change stays recorded until Redis accepted it.
func (c *cache) runInvalidations(ctx context.Context, pool *pgxpool.Pool) {
	tick := time.NewTicker(c.settings.invalidateInterval)
	defer tick.Stop()
	failing := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		err := c.applyInvalidations(ctx, pool)
		if err != nil && !failing && ctx.Err() == nil {
			telemetry.Logger(ctx).Warn("cache invalidation paused", "error", err)
		}
		failing = err != nil
	}
}

func (c *cache) applyInvalidations(ctx context.Context, pool *pgxpool.Pool) error {
	ctx, cancel := context.WithTimeout(ctx, c.settings.fillTimeout)
	defer cancel()
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	changes, err := catalogdb.New(tx).TakeCacheInvalidations(ctx)
	if err != nil {
		return err
	}
	for _, change := range changes {
		if err := c.Invalidate(ctx, change.CacheName, change.EntryID); err != nil {
			return err
		}
		c.lag.Record(ctx, max(0, time.Since(change.CreatedAt.Time).Seconds()))
	}
	return tx.Commit(ctx)
}
