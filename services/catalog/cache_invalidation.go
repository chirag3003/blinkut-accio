package main

import (
	"context"
	"time"

	"blinkut/internal/telemetry"
	catalogdb "blinkut/services/catalog/db/generated"

	"github.com/jackc/pgx/v5/pgxpool"
)

// runInvalidations applies committed changes to the cache. A change stays
// recorded until Redis accepted it.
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
	q := catalogdb.New(tx)
	changes, err := q.TakeCacheInvalidations(ctx)
	if err != nil {
		return err
	}
	for _, change := range changes {
		var err error
		if change.CacheName == "stock" {
			err = c.refreshStock(ctx, q, change.EntryID)
		} else {
			err = c.Invalidate(ctx, change.CacheName, change.EntryID)
		}
		if err != nil {
			return err
		}
		c.lag.Record(ctx, max(0, time.Since(change.CreatedAt.Time).Seconds()))
	}
	return tx.Commit(ctx)
}

func (c *cache) refreshStock(ctx context.Context, q *catalogdb.Queries, storeID string) error {
	stock, err := loadStock(ctx, q, storeID)
	if err != nil || len(stock.Levels) == 0 {
		return err
	}
	return c.WriteStock(ctx, storeID, stock.Generation, stock.Levels)
}
