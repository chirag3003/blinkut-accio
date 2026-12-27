package main

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"blinkut/internal/config"
	"blinkut/internal/postgres"
	"blinkut/internal/telemetry"
	inventorydb "blinkut/services/inventory/db/generated"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

// errStockInvariant wraps a write-path stock inconsistency such as an underflow
// after a locked reservation already ended.
var errStockInvariant = errors.New("stock invariant violated")

// inventoryMetrics holds the business counters and global active gauge for
// Inventory (Flow 08 §8.6). None of these instruments carry ID labels.
type inventoryMetrics struct {
	created             metric.Int64Counter
	expired             metric.Int64Counter
	released            metric.Int64Counter
	confirmed           metric.Int64Counter
	soldOut             metric.Int64Counter
	invariantViolations metric.Int64Counter
	active              metric.Int64Gauge
}

func newInventoryMetrics() (*inventoryMetrics, error) {
	meter := otel.Meter("blinkut")
	m := &inventoryMetrics{}
	var err error
	for _, c := range []struct {
		name string
		dst  *metric.Int64Counter
	}{
		{"inventory.reservations.created", &m.created},
		{"inventory.reservations.expired", &m.expired},
		{"inventory.reservations.released", &m.released},
		{"inventory.reservations.confirmed", &m.confirmed},
		{"inventory.reservations.sold_out", &m.soldOut},
		{"inventory.stock.invariant_violations", &m.invariantViolations},
	} {
		if *c.dst, err = meter.Int64Counter(c.name); err != nil {
			return nil, err
		}
		(*c.dst).Add(context.Background(), 0)
	}
	if m.active, err = meter.Int64Gauge("inventory.reservations.active"); err != nil {
		return nil, err
	}
	return m, nil
}

func (m *inventoryMetrics) recordStockError(ctx context.Context, err error) {
	if errors.Is(err, errStockInvariant) || postgres.IsError(err, "23514") {
		m.recordInvariantViolation(ctx, err.Error())
	}
}

func (m *inventoryMetrics) recordInvariantViolation(ctx context.Context, reason string) {
	m.invariantViolations.Add(ctx, 1)
	telemetry.Logger(ctx).Error("stock invariant violated", "reason", reason)
}

type stockKey struct {
	storeID, productID string
}

type stockViolation struct {
	totalStocked, available, reserved, sold, liveQty int64
}

// stockMonitor periodically reports global gauges and detects cross-table stock
// invariant violations from a single database snapshot. Every replica runs one;
// dashboards take the maximum of its global gauges across replicas.
type stockMonitor struct {
	pool     *pgxpool.Pool
	room     *waitingRoom
	metrics  *inventoryMetrics
	interval time.Duration
	seen     map[stockKey]stockViolation
}

// metricsQueryTimeout bounds the periodic database metrics queries so a slow
// database is not made slower by overlapping background samples.
const metricsQueryTimeout = 2 * time.Second

func newStockMonitor(pool *pgxpool.Pool, room *waitingRoom, metrics *inventoryMetrics) (*stockMonitor, error) {
	interval, err := config.Duration("INVENTORY_METRICS_INTERVAL", 15*time.Second)
	if err != nil {
		return nil, err
	}
	if interval < time.Millisecond {
		return nil, errors.New("INVENTORY_METRICS_INTERVAL must be at least 1ms")
	}
	return &stockMonitor{
		pool:     pool,
		room:     room,
		metrics:  metrics,
		interval: interval,
		seen:     make(map[stockKey]stockViolation),
	}, nil
}

func (m *stockMonitor) run(ctx context.Context) {
	m.sample(ctx)
	ticker := time.NewTicker(m.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		m.sample(ctx)
	}
}

func (m *stockMonitor) sample(ctx context.Context) {
	m.room.recordDepth(ctx)
	dbCtx, cancel := context.WithTimeout(ctx, metricsQueryTimeout)
	defer cancel()
	q := inventorydb.New(m.pool)
	if active, err := q.CountLiveReservations(dbCtx); err == nil {
		m.metrics.active.Record(ctx, active)
	} else if ctx.Err() == nil {
		slog.Warn("active reservation count failed", "error", err)
	}
	violations, err := q.ListStockInvariantViolations(dbCtx)
	if err != nil {
		if ctx.Err() == nil {
			slog.Warn("stock invariant check failed", "error", err)
		}
		return
	}
	current := make(map[stockKey]stockViolation, len(violations))
	for _, v := range violations {
		key := stockKey{storeID: v.StoreID, productID: v.ProductID}
		state := stockViolation{
			totalStocked: v.TotalStocked,
			available:    v.Available,
			reserved:     v.Reserved,
			sold:         v.Sold,
			liveQty:      v.LiveQty,
		}
		current[key] = state
		if prev, ok := m.seen[key]; !ok || prev != state {
			m.metrics.invariantViolations.Add(ctx, 1)
			slog.Error("stock invariant violated",
				"store_id", v.StoreID, "product_id", v.ProductID,
				"total_stocked", v.TotalStocked, "available", v.Available,
				"reserved", v.Reserved, "sold", v.Sold, "live_qty", v.LiveQty)
		}
	}
	m.seen = current
}
