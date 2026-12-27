package main

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	catalogdb "blinkut/services/catalog/db/generated"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"
)

// Metadata: catalog:products and catalog:categories hold ID → JSON, plus an
// index naming every ID, without which the hash is not a complete set. The
// token key changes on every invalidation, so a load that read PostgreSQL
// before a change cannot write what it read after it.

const indexField = "\x00index"

type cachedSet[T any] struct {
	name       string
	soft, hard time.Duration
	load       func(context.Context) (map[string]T, error)
}

func (s cachedSet[T]) key() string   { return "catalog:" + s.name }
func (s cachedSet[T]) token() string { return "catalog:" + s.name + ":token" }

type setIndex struct {
	SoftExpiresAt int64    `json:"soft_expires_at"`
	IDs           []string `json:"ids"`
}

var fillSet = goredis.NewScript(`
if (redis.call('GET', KEYS[2]) or '') ~= ARGV[1] then return 0 end
redis.call('DEL', KEYS[1])
for i = 3, #ARGV, 2 do redis.call('HSET', KEYS[1], ARGV[i], ARGV[i+1]) end
redis.call('PEXPIRE', KEYS[1], ARGV[2])
return 1`)

var invalidateEntry = goredis.NewScript(`
redis.call('SET', KEYS[2], ARGV[1])
redis.call('HDEL', KEYS[1], ARGV[2], ARGV[3])
return 1`)

// readSet serves a complete cached set, refreshing it in the background once
// it is past its soft lifetime. Redis removes it at its hard lifetime.
func readSet[T any](ctx context.Context, c *cache, set cachedSet[T]) (map[string]T, error) {
	var token *goredis.StringCmd
	var fields *goredis.MapStringStringCmd
	err := c.call(ctx, "read", func(ctx context.Context) error {
		pipe := c.redis.Pipeline()
		token, fields = pipe.Get(ctx, set.token()), pipe.HGetAll(ctx, set.key())
		_, err := pipe.Exec(ctx)
		return err
	})
	var values map[string]T
	var softExpiresAt int64
	var current string
	if err == nil {
		current = token.Val()
		values, softExpiresAt = decodeSet[T](fields.Val())
	}
	flight := func() <-chan singleflight.Result {
		return c.startFlight(ctx, set.key()+"\x00"+current, func(ctx context.Context) (any, error) {
			return fill(ctx, c, set, current)
		})
	}
	switch {
	case values == nil:
		c.count(ctx, set.name, "miss")
		return await[map[string]T](ctx, flight())
	case time.Now().UnixMilli() >= softExpiresAt:
		c.count(ctx, set.name, "stale")
		flight()
	default:
		c.count(ctx, set.name, "hit")
	}
	return values, nil
}

// holdsProducts reports whether Redis has a complete set of products, stale or
// not, to serve without the database. It starts no load and, being a probe,
// stays clear of the circuit breaker.
func (c *cache) holdsProducts(ctx context.Context) error {
	fields, err := c.redis.HGetAll(ctx, c.products.key()).Result()
	if err != nil {
		return err
	}
	if values, _ := decodeSet[productMetadata](fields); len(values) == 0 {
		return errors.New("no cached products")
	}
	return nil
}

// decodeSet returns nil unless every entry the index names is present.
func decodeSet[T any](fields map[string]string) (map[string]T, int64) {
	var index setIndex
	if json.Unmarshal([]byte(fields[indexField]), &index) != nil {
		return nil, 0
	}
	values := make(map[string]T, len(index.IDs))
	for _, id := range index.IDs {
		var value T
		if json.Unmarshal([]byte(fields[id]), &value) != nil {
			return nil, 0
		}
		values[id] = value
	}
	return values, index.SoftExpiresAt
}

// fill loads a set and caches it, unless it was invalidated since token.
func fill[T any](ctx context.Context, c *cache, set cachedSet[T], token string) (map[string]T, error) {
	values, err := set.load(ctx)
	if err != nil {
		return nil, err
	}
	index := setIndex{SoftExpiresAt: time.Now().Add(set.soft).UnixMilli(), IDs: make([]string, 0, len(values))}
	args := []any{token, set.hard.Milliseconds()}
	for id, value := range values {
		encoded, err := json.Marshal(value)
		if err != nil {
			return nil, err
		}
		index.IDs = append(index.IDs, id)
		args = append(args, id, encoded)
	}
	encoded, err := json.Marshal(index)
	if err != nil {
		return nil, err
	}
	args = append(args, indexField, encoded)
	// Best effort: the failure is counted and the next read loads again.
	_ = c.call(ctx, "fill", func(ctx context.Context) error {
		return fillSet.Run(ctx, c.redis, []string{set.key(), set.token()}, args...).Err()
	})
	return values, nil
}

// Invalidate drops one entry of "products" or "categories" after its change
// committed.
func (c *cache) Invalidate(ctx context.Context, name, id string) error {
	key := "catalog:" + name
	return c.call(ctx, "invalidate", func(ctx context.Context) error {
		return invalidateEntry.Run(ctx, c.redis, []string{key, key + ":token"}, uuid.NewString(), id, indexField).Err()
	})
}

func (c *cache) loadProducts(ctx context.Context) (map[string]productMetadata, error) {
	rows, err := catalogdb.New(c.pool).ListActiveProducts(ctx)
	if err != nil {
		return nil, err
	}
	products := make(map[string]productMetadata, len(rows))
	for _, row := range rows {
		products[row.ID] = productMetadata{
			ID: row.ID, Name: row.Name, Brand: textPtr(row.Brand), Description: textPtr(row.Description),
			Quantity: row.Quantity, Unit: row.Unit, MRP: row.Mrp, SellingPrice: row.SellingPrice,
			PriceVersion: row.PriceVersion, CategoryID: row.CategoryID, ImageURL: textPtr(row.ImageUrl),
			IsFlashSale: row.IsFlashSale,
		}
	}
	return products, nil
}

func (c *cache) loadCategories(ctx context.Context) (map[string]category, error) {
	rows, err := catalogdb.New(c.pool).ListActiveCategories(ctx)
	if err != nil {
		return nil, err
	}
	categories := make(map[string]category, len(rows))
	for _, row := range rows {
		id := row.ID.String()
		categories[id] = category{ID: id, Name: row.Name, ImageURL: textPtr(row.ImageUrl)}
	}
	return categories, nil
}
