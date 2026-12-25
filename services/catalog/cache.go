// The Redis cache of Flow 03 §§3.7–3.10. Handlers and the projector use only
// what is here: Products, Categories, Stock and WriteStock. PostgreSQL stays
// authoritative: a Redis failure is a cache miss, never an error for a reader.
// Stock marks what health.go cannot vouch for.
package main

import (
	"context"
	"errors"
	"sync"
	"time"

	"blinkut/internal/telemetry"

	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"
	"github.com/sony/gobreaker/v2"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"golang.org/x/sync/singleflight"
)

type cache struct {
	redis    *goredis.Client
	pool     *pgxpool.Pool
	settings cacheSettings
	health   *stockHealth
	breaker  *gobreaker.CircuitBreaker[struct{}]
	// flights collapses concurrent loads of one key; loading tracks them.
	flights  singleflight.Group
	loading  sync.WaitGroup
	products cachedSet[productMetadata]
	// categories is read by GET /api/categories.
	categories cachedSet[category]

	reads, failures metric.Int64Counter
	lag             metric.Float64Histogram
}

func newCache(redis *goredis.Client, pool *pgxpool.Pool, settings cacheSettings) (*cache, error) {
	c := &cache{redis: redis, pool: pool, settings: settings}
	c.products = cachedSet[productMetadata]{
		name: "products", soft: settings.productSoft, hard: settings.productHard, load: c.loadProducts,
	}
	c.categories = cachedSet[category]{
		name: "categories", soft: settings.categorySoft, hard: settings.categoryHard, load: c.loadCategories,
	}
	// Flow 07 §7.7.2's opening and recovery rules.
	c.breaker = gobreaker.NewCircuitBreaker[struct{}](gobreaker.Settings{
		Name: "catalog-redis", MaxRequests: 3,
		Interval: 10 * time.Second, BucketPeriod: time.Second, Timeout: 5 * time.Second,
		ReadyToTrip: func(n gobreaker.Counts) bool {
			counted := n.TotalSuccesses + n.TotalFailures
			return n.ConsecutiveFailures >= 10 || (counted >= 20 && 2*n.TotalFailures >= counted)
		},
		IsExcluded: func(err error) bool { return errors.Is(err, context.Canceled) },
		OnStateChange: func(name string, from, to gobreaker.State) {
			telemetry.Logger(context.Background()).Warn("circuit breaker changed state",
				"caller", "catalog", "dependency", "redis", "from", from.String(), "to", to.String())
		},
	})
	meter := otel.Meter("blinkut")
	var err error
	if c.reads, err = meter.Int64Counter("catalog.cache.reads"); err != nil {
		return nil, err
	}
	if c.failures, err = meter.Int64Counter("catalog.cache.failures"); err != nil {
		return nil, err
	}
	c.lag, err = meter.Float64Histogram("catalog.cache.lag", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60))
	return c, err
}

// Products returns every active product by ID.
func (c *cache) Products(ctx context.Context) (map[string]productMetadata, error) {
	return readSet(ctx, c, c.products)
}

// Categories returns every active category by ID.
func (c *cache) Categories(ctx context.Context) (map[string]category, error) {
	return readSet(ctx, c, c.categories)
}

type stockLevel struct {
	Available, Version int64
	// Unknown means Available must not be shown or read as sold out.
	Unknown bool
}

// storeStock is one store's availability. Levels has only the products the
// store sells: absence is never zero stock.
type storeStock struct {
	Active bool
	Levels map[string]stockLevel
}

// Stock returns the availability of productIDs at each store, refilling what
// Redis does not hold from the projection. Levels that may be out of date come
// back Unknown.
func (c *cache) Stock(ctx context.Context, storeIDs, productIDs []string) (map[string]storeStock, error) {
	// Read before the entries: what it calls healthy was cached before it did.
	health := c.health.view()
	fields := append([]string{storeField}, productIDs...)
	reads := make([]*goredis.SliceCmd, len(storeIDs))
	err := c.call(ctx, "read", func(ctx context.Context) error {
		pipe := c.redis.Pipeline()
		for i, id := range storeIDs {
			reads[i] = pipe.HMGet(ctx, stockKey(id), fields...)
		}
		_, err := pipe.Exec(ctx)
		return err
	})
	out := make(map[string]storeStock, len(storeIDs))
	for i, storeID := range storeIDs {
		if err == nil {
			if stock, ok := decodeStock(productIDs, reads[i].Val()); ok {
				c.count(ctx, "stock", "hit")
				out[storeID] = c.markUnknown(ctx, health, storeID, productIDs, stock)
				continue
			}
		}
		c.count(ctx, "stock", "miss")
		stock, err := await[storeStock](ctx, c.startFlight(ctx, stockKey(storeID), func(ctx context.Context) (any, error) {
			return c.refillStock(ctx, storeID, productIDs)
		}))
		if err != nil {
			return nil, err
		}
		out[storeID] = c.markUnknown(ctx, health, storeID, productIDs, stock)
	}
	return out, nil
}

// WriteStock caches committed projection rows of one store.
func (c *cache) WriteStock(ctx context.Context, storeID string, levels map[string]stockLevel) error {
	entries := make(map[string]stockEntry, len(levels))
	for id, level := range levels {
		entries[id] = stockEntry{Available: &level.Available, Version: level.Version}
	}
	return c.writeStock(ctx, storeID, entries)
}
