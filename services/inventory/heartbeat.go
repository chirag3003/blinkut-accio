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
	h.blockedKeys, err = otel.Meter("blinkut").Int64Gauge("inventory.outbox.blocked_keys")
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

// reportBlocked samples the number of blocked keys on every replica. A gauge
// keeps its last value, so one recorded only by the replica writing a beat
// would outlive that replica's turn.
func (h *heartbeat) reportBlocked(ctx context.Context) {
	tick := time.NewTicker(h.interval)
	defer tick.Stop()
	for {
		if err := h.sampleBlocked(ctx); err != nil && ctx.Err() == nil {
			slog.Warn("blocked stock keys could not be counted", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func (h *heartbeat) sampleBlocked(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, h.interval)
	defer cancel()
	// As many as a beat reports.
	waiting, err := inventorydb.New(h.pool).OldestUnpublishedStock(ctx, events.MaxBlockedAggregates)
	if err != nil {
		return err
	}
	var blocked int64
	for _, w := range waiting {
		if w.AgeSeconds >= h.blockedAfter.Seconds() {
			blocked++
		}
	}
	h.blockedKeys.Record(ctx, blocked)
	return nil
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
	if len(waiting) > 0 {
		data.OldestUnpublishedAgeMS = int64(max(0, waiting[0].AgeSeconds) * 1000)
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
	env, err := events.NewInventoryHeartbeat(claimed.Version, data, claimed.EmittedAt.Time)
	if err != nil {
		return err
	}
	if err := q.DropRejectedHeartbeats(ctx); err != nil {
		return err
	}
	return insertInventoryOutbox(ctx, q, env, events.RoutingInventoryHeartbeat)
}
