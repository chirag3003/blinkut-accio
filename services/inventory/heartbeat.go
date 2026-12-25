package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"blinkut/internal/config"
	"blinkut/internal/events"
	inventorydb "blinkut/services/inventory/db/generated"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

// heartbeat tells Catalog, through the outbox like any stock event, that the
// stream is alive and which stock keys are stuck (Flow 06 §6.22). Every
// replica runs one; the database lets one write each beat.
type heartbeat struct {
	pool *pgxpool.Pool
	// A key is blocked once its oldest event has waited for blockedAfter.
	interval, blockedAfter time.Duration

	blockedKeys metric.Int64Gauge
	oldestAge   metric.Float64Gauge
}

func newHeartbeat(pool *pgxpool.Pool) (*heartbeat, error) {
	h := &heartbeat{pool: pool}
	var err error
	if h.interval, err = config.Duration("INVENTORY_HEARTBEAT_INTERVAL", 5*time.Second); err != nil {
		return nil, err
	}
	if h.blockedAfter, err = config.Duration("INVENTORY_HEARTBEAT_BLOCKED_AFTER", 10*time.Second); err != nil {
		return nil, err
	}
	meter := otel.Meter("blinkut")
	if h.blockedKeys, err = meter.Int64Gauge("inventory.outbox.blocked_keys"); err != nil {
		return nil, err
	}
	h.oldestAge, err = meter.Float64Gauge("inventory.outbox.oldest_unpublished_age", metric.WithUnit("s"))
	return h, err
}

func (h *heartbeat) run(ctx context.Context) {
	// Looking more often than the interval keeps beats evenly spaced, whichever
	// replica writes them.
	tick := time.NewTicker(max(h.interval/10, time.Millisecond))
	defer tick.Stop()
	for {
		if err := withTx(ctx, h.pool, func(q *inventorydb.Queries) error { return h.beat(ctx, q) }); err != nil && ctx.Err() == nil {
			slog.Error("inventory heartbeat failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// beat writes one heartbeat if it is due.
func (h *heartbeat) beat(ctx context.Context, q *inventorydb.Queries) error {
	claimed, err := q.ClaimHeartbeat(ctx, h.interval.Seconds())
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	// One more than is reported shows an overflow.
	waiting, err := q.OldestUnpublishedStock(ctx, events.MaxBlockedAggregates+1)
	if err != nil {
		return err
	}
	var data events.InventoryHeartbeatData
	var oldest float64
	if len(waiting) > 0 {
		oldest = max(0, waiting[0].AgeSeconds)
		data.OldestUnpublishedAgeMS = int64(oldest * 1000)
	}
	for _, w := range waiting {
		if w.AgeSeconds < h.blockedAfter.Seconds() {
			break // Oldest first.
		}
		if len(data.BlockedAggregates) == events.MaxBlockedAggregates {
			data.Overflow = true
			break
		}
		blocked := events.BlockedStock{RequiredVersion: w.RequiredVersion}
		if err := json.Unmarshal(w.AggregateID, &blocked.StockKey); err != nil {
			return err
		}
		data.BlockedAggregates = append(data.BlockedAggregates, blocked)
	}
	h.blockedKeys.Record(ctx, int64(len(data.BlockedAggregates)))
	h.oldestAge.Record(ctx, oldest)

	env, err := events.NewInventoryHeartbeat(claimed.Version, data, claimed.EmittedAt.Time)
	if err != nil {
		return err
	}
	if err := q.DropRejectedHeartbeats(ctx); err != nil {
		return err
	}
	return insertInventoryOutbox(ctx, q, env, events.RoutingInventoryHeartbeat)
}
