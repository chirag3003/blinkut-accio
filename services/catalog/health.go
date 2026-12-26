// Which stock may be shown (Flow 06 §6.22). The projector records what
// Inventory reports and what it cannot apply itself; every replica reloads
// that into a view, and cache.Stock marks the keys it cannot vouch for.
// UNKNOWN is never cached: it is laid over each read, hits included.
package main

import (
	"context"
	"errors"
	"maps"
	"sync/atomic"
	"time"

	"blinkut/internal/config"
	"blinkut/internal/events"
	"blinkut/internal/telemetry"
	catalogdb "blinkut/services/catalog/db/generated"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

type stockHealth struct {
	pool *pgxpool.Pool
	// A heartbeat or a quarantined event older than unknownAfter degrades.
	unknownAfter, refresh, timeout time.Duration
	current                        atomic.Pointer[healthView]
	// letters remembers what each dead letter names. Only load uses it.
	letters map[[16]byte]stockFailure

	blockedKeys, broadGauge metric.Int64Gauge
}

// healthView is one reading of the shared health state.
type healthView struct {
	// unbounded means that the affected keys cannot all be named.
	unbounded bool
	// lostAt is when the newest heartbeat grows too old, zero before the first.
	lostAt time.Time
	keys   map[events.StockKey]keyHealth
	// replacing means that the projection awaits, or is only just catching up
	// after, a rebuild. Not even a key it lacks is known to be unsold.
	replacing bool
	// generation is the projection's. Stock of an older one is not shown.
	generation int64
}

type keyHealth struct {
	// blocked keys are UNKNOWN. Others are too while the version at hand is
	// older than floor.
	blocked bool
	floor   int64
}

// broad reports that every key is UNKNOWN.
func (v *healthView) broad() bool {
	return v.unbounded || v.replacing || (!v.lostAt.IsZero() && time.Now().After(v.lostAt))
}

// newStockHealth reads CATALOG_UNKNOWN_AFTER, CATALOG_HEALTH_REFRESH and
// CATALOG_HEALTH_TIMEOUT.
func newStockHealth(pool *pgxpool.Pool) (*stockHealth, error) {
	h := &stockHealth{pool: pool, letters: make(map[[16]byte]stockFailure)}
	var err error
	if h.unknownAfter, err = config.Duration("CATALOG_UNKNOWN_AFTER", 10*time.Second); err != nil {
		return nil, err
	}
	if h.refresh, err = config.Duration("CATALOG_HEALTH_REFRESH", 500*time.Millisecond); err != nil {
		return nil, err
	}
	if h.timeout, err = config.Duration("CATALOG_HEALTH_TIMEOUT", 3*time.Second); err != nil {
		return nil, err
	}
	meter := otel.Meter("blinkut")
	if h.blockedKeys, err = meter.Int64Gauge("catalog.stock.unknown_keys"); err != nil {
		return nil, err
	}
	h.broadGauge, err = meter.Int64Gauge("catalog.stock.all_unknown")
	return h, err
}

// unknown reports that a key's quantity, as of version, cannot be shown.
func (v *healthView) unknown(storeID, productID string, version int64) bool {
	k := v.keys[events.StockKey{StoreID: storeID, ProductID: productID}]
	return v.broad() || k.blocked || version < k.floor
}

// view returns the latest reading. Before the first, nothing can be vouched for.
func (h *stockHealth) view() *healthView {
	if v := h.current.Load(); v != nil {
		return v
	}
	return &healthView{unbounded: true}
}

// run reloads the view until ctx ends. While PostgreSQL is away the last one
// stands, and its heartbeat ages.
func (h *stockHealth) run(ctx context.Context) {
	tick := time.NewTicker(h.refresh)
	defer tick.Stop()
	failing := false
	for {
		err := h.load(ctx)
		if err != nil && !failing && ctx.Err() == nil {
			telemetry.Logger(ctx).Warn("stock health reload paused", "error", err)
		}
		failing = err != nil
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func (h *stockHealth) load(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, h.timeout)
	defer cancel()
	// One snapshot, so markers agree with the projection's versions.
	tx, err := h.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	q := catalogdb.New(tx)
	v := &healthView{keys: make(map[events.StockKey]keyHealth)}

	beat, err := q.GetStockHeartbeat(ctx)
	switch {
	case err == nil:
		v.unbounded = beat.Unbounded
		v.lostAt = time.Now().Add(h.unknownAfter - time.Duration(beat.AgeSeconds*float64(time.Second)))
	case !errors.Is(err, pgx.ErrNoRows):
		return err
	}
	state, err := q.GetProjectionState(ctx, stockConsumerName)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	v.generation = state.Generation
	v.replacing = err == nil && (state.Status != "READY" || beat.Version < state.RequiredHeartbeat)
	markers, err := q.ListStockMarkers(ctx)
	if err != nil {
		return err
	}
	for _, m := range markers {
		v.require(events.StockKey{StoreID: m.StoreID, ProductID: m.ProductID}, keyHealth{blocked: m.Blocked, floor: m.RequiredVersion})
	}
	if err := h.addLocalFailures(ctx, q, v); err != nil {
		return err
	}
	h.current.Store(v)

	var blocked, broad int64
	for _, k := range v.keys {
		if k.blocked {
			blocked++
		}
	}
	if v.broad() {
		broad = 1
	}
	h.blockedKeys.Record(ctx, blocked)
	h.broadGauge.Record(ctx, broad)
	return nil
}

func (v *healthView) require(key events.StockKey, k keyHealth) {
	old := v.keys[key]
	v.keys[key] = keyHealth{blocked: old.blocked || k.blocked, floor: max(old.floor, k.floor)}
}

// markUnknown returns stock with the keys that cannot be vouched for marked.
// A cached entry older than a key's floor is read again first.
func (c *cache) markUnknown(ctx context.Context, v *healthView, storeID string, productIDs []string, stock storeStock) storeStock {
	if !stock.Active {
		return stock
	}
	if !v.broad() && c.stale(v, storeID, productIDs, stock) {
		// Not the flight of an ordinary miss, which may have started earlier.
		fresh, err := await[storeStock](ctx, c.startFlight(ctx, "fresh:"+stockKey(storeID), func(ctx context.Context) (any, error) {
			return c.refillStock(ctx, storeID, productIDs)
		}))
		if err == nil && fresh.Active {
			stock = fresh
		}
	}
	// A refill's answer is shared with every caller that joined it.
	levels := maps.Clone(stock.Levels)
	for _, id := range productIDs {
		level, sold := levels[id]
		// A blocked key with no row yet is listed too: Inventory sells it.
		blocked := v.keys[events.StockKey{StoreID: storeID, ProductID: id}].blocked
		if blocked || (sold && (v.unknown(storeID, id, level.Version) || stock.Generation < v.generation)) {
			level.Unknown = true
			levels[id] = level
		}
	}
	stock.Levels = levels
	return stock
}

// stale reports that an entry is older than a key's recovery requires.
func (c *cache) stale(v *healthView, storeID string, productIDs []string, stock storeStock) bool {
	if stock.Generation < v.generation {
		return true
	}
	for _, id := range productIDs {
		k := v.keys[events.StockKey{StoreID: storeID, ProductID: id}]
		if !k.blocked && k.floor > 0 && stock.Levels[id].Version < k.floor {
			return true
		}
	}
	return false
}
