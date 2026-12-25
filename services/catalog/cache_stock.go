package main

import (
	"context"
	"encoding/json"
	"math/rand/v2"

	catalogdb "blinkut/services/catalog/db/generated"

	goredis "github.com/redis/go-redis/v9"
)

// Stock: catalog:stock:<store_id> holds product ID → {available_qty, version},
// each field expiring on its own. An entry without available_qty, at version
// 0, records that the projection has no row; any real snapshot replaces it.
// The store field, likewise at version 0, records that the store is active.
// All carry the projection's generation: once the projection was replaced,
// entries of an earlier one are stale whatever their version.

const storeField = "\x00store"

type stockEntry struct {
	Available  *int64 `json:"available_qty,omitempty"`
	Version    int64  `json:"version"`
	Generation int64  `json:"generation,omitempty"`
}

// writeEntries takes the generation, then field, version, value and lifetime
// per entry. An equal or older version of the same generation, or an older
// generation, neither overwrites nor extends.
var writeEntries = goredis.NewScript(`
local generation = tonumber(ARGV[1])
for i = 2, #ARGV, 4 do
  local current = redis.call('HGET', KEYS[1], ARGV[i])
  local known = current and cjson.decode(current)
  local held = known and (known.generation or 0)
  if not known or held < generation or (held == generation and known.version < tonumber(ARGV[i+1])) then
    redis.call('HSET', KEYS[1], ARGV[i], ARGV[i+2])
    redis.call('HPEXPIRE', KEYS[1], ARGV[i+3], 'FIELDS', 1, ARGV[i])
  end
end
return 1`)

func stockKey(storeID string) string { return "catalog:stock:" + storeID }

// decodeStock reports false if any field is missing.
func decodeStock(productIDs []string, values []any) (storeStock, bool) {
	stock := storeStock{Active: true, Levels: make(map[string]stockLevel, len(productIDs))}
	for i, value := range values {
		var entry stockEntry
		encoded, ok := value.(string)
		if !ok || json.Unmarshal([]byte(encoded), &entry) != nil {
			return storeStock{}, false
		}
		if i == 0 || entry.Generation < stock.Generation {
			stock.Generation = entry.Generation
		}
		if i > 0 && entry.Available != nil {
			stock.Levels[productIDs[i-1]] = stockLevel{Available: *entry.Available, Version: entry.Version}
		}
	}
	return stock, true
}

// refillStock reads the store's whole projection, so callers that join this
// flight find their products in the answer whichever ones they asked for.
func (c *cache) refillStock(ctx context.Context, storeID string, productIDs []string) (storeStock, error) {
	stock, err := loadStock(ctx, catalogdb.New(c.pool), storeID)
	if err != nil || !stock.Active {
		return stock, err
	}
	entries := map[string]stockEntry{storeField: {}}
	for _, id := range productIDs {
		entries[id] = stockEntry{}
	}
	for id, level := range stock.Levels {
		entries[id] = stockEntry{Available: &level.Available, Version: level.Version}
	}
	_ = c.writeStock(ctx, storeID, stock.Generation, entries) // Best effort, counted.
	return stock, nil
}

func (c *cache) writeStock(ctx context.Context, storeID string, generation int64, entries map[string]stockEntry) error {
	args := make([]any, 1, 1+4*len(entries))
	args[0] = generation
	spread := c.settings.stockTTLMax - c.settings.stockTTLMin
	for field, entry := range entries {
		entry.Generation = generation
		encoded, err := json.Marshal(entry)
		if err != nil {
			return err
		}
		ttl := c.settings.stockTTLMin + rand.N(spread+1)
		args = append(args, field, entry.Version, encoded, ttl.Milliseconds())
	}
	return c.call(ctx, "stock_write", func(ctx context.Context) error {
		return writeEntries.Run(ctx, c.redis, []string{stockKey(storeID)}, args...).Err()
	})
}

func loadStock(ctx context.Context, q *catalogdb.Queries, storeID string) (storeStock, error) {
	rows, err := q.StoreStock(ctx, catalogdb.StoreStockParams{ConsumerName: stockConsumerName, StoreID: storeID})
	if err != nil || len(rows) == 0 || !rows[0].IsActive {
		return storeStock{}, err
	}
	stock := storeStock{Active: true, Generation: rows[0].Generation, Levels: make(map[string]stockLevel, len(rows))}
	for _, row := range rows {
		if row.ProductID.Valid {
			stock.Levels[row.ProductID.String] = stockLevel{Available: row.AvailableQty.Int64, Version: row.Version.Int64}
		}
	}
	return stock, nil
}
