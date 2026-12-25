package integration

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"blinkut/internal/postgres"
	"blinkut/internal/redis"

	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"
)

const cacheStore, cacheStockKey = "cache-store", "catalog:stock:cache-store"

// TestCatalogCacheSlowReader holds a reader between its PostgreSQL read and its
// cache write while a newer version commits and reaches the cache.
func TestCatalogCacheSlowReader(t *testing.T) {
	s := NewStack(t)
	proxy := NewRedisProxy(t, s)
	rdb := testRedis(t, s)
	long := []string{"CATALOG_CACHE_STOCK_TTL_MIN=60s", "CATALOG_CACHE_STOCK_TTL_MAX=61s", "PROXY_TIMEOUT=30s"}
	inventory := s.Start(t, "inventory", InternalAuthEnv()...)
	primary := s.Start(t, "catalog", append(InternalAuthEnv(), long...)...)
	gateway := s.Start(t, "gateway", append(InternalAuthEnv(), "EVAL_ENABLED=true",
		"INVENTORY_URL="+inventory.URL, "CATALOG_URL="+primary.URL)...)
	EvalSetup(t, gateway.URL, cacheStore, "milk", 6, 1)
	WaitForAvailability(t, gateway.URL, cacheStore, "milk", "IN_STOCK", 0)

	// The slow replica stands by and never applies invalidations, so the only
	// scripts it runs are its readers' cache writes.
	slow := s.Start(t, "catalog", append(long, "REDIS_URL="+proxy.URL, "CATALOG_CACHE_TIMEOUT=20s",
		"CATALOG_CACHE_FILL_TIMEOUT=25s", "CATALOG_CACHE_INVALIDATE_INTERVAL=1h")...)
	slowGateway := s.Start(t, "gateway", "CATALOG_URL="+slow.URL, "PROXY_TIMEOUT=30s")

	// holdSlowReader empties key, then stops the slow replica's write of what
	// it read. The returned function lets it through and waits for the reader.
	holdSlowReader := func(t *testing.T, key string) func() {
		t.Helper()
		if err := rdb.Del(t.Context(), key).Err(); err != nil {
			t.Fatal(err)
		}
		held, release := proxy.HoldNextScript(t)
		done := make(chan int, 1)
		go func() {
			status, _ := slowGet(slowGateway.URL + "/api/stores/" + cacheStore + "/products")
			done <- status
		}()
		select {
		case <-held:
		case status := <-done:
			t.Fatalf("the slow reader answered %d without writing the cache", status)
		case <-time.After(10 * time.Second):
			t.Fatal("the slow reader never wrote the cache")
		}
		return func() {
			release()
			if status := <-done; status != http.StatusOK {
				t.Fatalf("slow reader: HTTP %d", status)
			}
		}
	}

	t.Run("an older stock version does not overwrite a newer one", func(t *testing.T) {
		release := holdSlowReader(t, cacheStockKey)
		publishStock(t, s, stockPayload(t, cacheStore, "milk", 100, 2))
		Eventually(t, 6*time.Second, func() bool { return cachedVersion(t, rdb, "milk") == 100 })
		before := fieldTTL(t, rdb, "milk")
		release()
		if version := cachedVersion(t, rdb, "milk"); version != 100 {
			t.Fatalf("cached version %d, want 100", version)
		}
		if after := fieldTTL(t, rdb, "milk"); after > before {
			t.Fatalf("an older write extended the entry from %s to %s", before, after)
		}
		WaitForAvailability(t, gateway.URL, cacheStore, "milk", "LOW_STOCK", 2)
	})

	t.Run("an equal stock version does not extend an entry", func(t *testing.T) {
		release := holdSlowReader(t, cacheStockKey)
		WaitForAvailability(t, gateway.URL, cacheStore, "milk", "LOW_STOCK", 2)
		Eventually(t, 6*time.Second, func() bool { return fieldTTL(t, rdb, "milk") < 59*time.Second })
		before := fieldTTL(t, rdb, "milk")
		release()
		if after := fieldTTL(t, rdb, "milk"); after > before {
			t.Fatalf("an equal write extended the entry from %s to %s", before, after)
		}
	})

	t.Run("a product read before a change is not cached after its invalidation", func(t *testing.T) {
		release := holdSlowReader(t, "catalog:products")
		mustRunCommand(t, s, "update-product", "-product", "milk", "-price", "2500")
		// Wait for the invalidation, then for the primary to cache the change.
		pool := testPool(t, s)
		Eventually(t, 6*time.Second, func() bool {
			var pending int
			if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM catalog.cache_invalidations`).Scan(&pending); err != nil {
				t.Fatal(err)
			}
			return pending == 0
		})
		waitForPrice(t, gateway.URL, "milk", 2500)
		release()
		if cached := rdb.HGet(t.Context(), "catalog:products", "milk").Val(); !strings.Contains(cached, `"selling_price":2500`) {
			t.Fatalf("cached product after the slow write: %s", cached)
		}
		waitForPrice(t, gateway.URL, "milk", 2500)
	})
}

func TestCatalogCacheFreshness(t *testing.T) {
	s := NewStack(t)
	rdb := testRedis(t, s)
	pool := testPool(t, s)
	inventory := s.Start(t, "inventory", InternalAuthEnv()...)
	catalog := s.Start(t, "catalog", append(InternalAuthEnv(), "PROXY_TIMEOUT=20s")...)
	gateway := s.Start(t, "gateway", append(InternalAuthEnv(), "EVAL_ENABLED=true", "PROXY_TIMEOUT=20s",
		"INVENTORY_URL="+inventory.URL, "CATALOG_URL="+catalog.URL)...)
	EvalSetup(t, gateway.URL, cacheStore, "milk", 6, 1)
	EvalSetup(t, gateway.URL, cacheStore, "bread", 3, 1)
	EvalSetup(t, gateway.URL, "other-store", "eggs", 3, 1)
	WaitForAvailability(t, gateway.URL, cacheStore, "milk", "IN_STOCK", 0)
	WaitForAvailability(t, gateway.URL, cacheStore, "bread", "LOW_STOCK", 3)

	listedIDs := func(t *testing.T) string {
		t.Helper()
		listing, err := storeListing(t, gateway.URL, cacheStore, "")
		if err != nil {
			t.Fatal(err)
		}
		var ids []string
		for _, p := range listing.Products {
			ids = append(ids, p.ID)
		}
		return strings.Join(ids, ",")
	}

	t.Run("a partly filled cache is never a complete listing", func(t *testing.T) {
		for range 2 { // Refilled, then served from the cache.
			if got := listedIDs(t); got != "bread,milk" {
				t.Fatalf("listed %q; a product the store does not sell must be absent", got)
			}
		}
		for key, field := range map[string]string{cacheStockKey: "bread", "catalog:products": "milk"} {
			if n := rdb.HDel(t.Context(), key, field).Val(); n != 1 {
				t.Fatalf("%s had no field %s", key, field)
			}
			if got := listedIDs(t); got != "bread,milk" {
				t.Fatalf("listing without %s %s: %q", key, field, got)
			}
			WaitForAvailability(t, gateway.URL, cacheStore, "bread", "LOW_STOCK", 3)
		}
	})

	t.Run("concurrent refills collapse to one", func(t *testing.T) {
		tx, err := pool.Begin(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(t.Context())
		if _, err := tx.Exec(t.Context(), `LOCK TABLE catalog.inventory_projection IN ACCESS EXCLUSIVE MODE`); err != nil {
			t.Fatal(err)
		}
		if err := rdb.Del(t.Context(), cacheStockKey).Err(); err != nil {
			t.Fatal(err)
		}
		const readers = 10
		before := commandCalls(t, rdb, "hmget")
		done := make(chan int, readers)
		for range readers {
			go func() {
				status, _ := slowGet(gateway.URL + "/api/stores/" + cacheStore + "/products")
				done <- status
			}()
		}
		Eventually(t, 5*time.Second, func() bool { return commandCalls(t, rdb, "hmget") >= before+readers })
		refills := func() (n int) {
			if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM pg_stat_activity
				WHERE wait_event_type = 'Lock' AND query LIKE '%name: StoreStock %'`).Scan(&n); err != nil {
				t.Fatal(err)
			}
			return n
		}
		Eventually(t, 5*time.Second, func() bool { return refills() > 0 })
		if n := refills(); n != 1 {
			t.Fatalf("%d concurrent refills of one store", n)
		}
		if err := tx.Rollback(t.Context()); err != nil {
			t.Fatal(err)
		}
		for range readers {
			if status := <-done; status != http.StatusOK {
				t.Fatalf("reader: HTTP %d", status)
			}
		}
	})

	t.Run("a committed change invalidates products and categories", func(t *testing.T) {
		const id = "21a3ad27-c4b9-41f2-8064-e4951013b79a"
		categories := func(want string) {
			t.Helper()
			Eventually(t, 6*time.Second, func() bool {
				status, body := slowGet(gateway.URL + "/api/categories")
				return status == http.StatusOK && string(body) == want
			})
			status, body := slowGet(gateway.URL + "/api/categories")
			validateOpenAPIResponse(t, "/api/categories", http.MethodGet, status, string(body))
		}
		categories(`{"categories":[]}`)
		pgExec(t, pool, `INSERT INTO catalog.categories (id, name) VALUES ('`+id+`', 'Dairy')`)
		categories(`{"categories":[{"id":"` + id + `","name":"Dairy","image_url":null}]}`)
		pgExec(t, pool, `UPDATE catalog.categories SET is_active = FALSE`)
		categories(`{"categories":[]}`)
		mustRunCommand(t, s, "update-product", "-product", "milk", "-price", "2500")
		waitForPrice(t, gateway.URL, "milk", 2500)
	})

	t.Run("a soft-expired entry is served while it refreshes", func(t *testing.T) {
		catalog.Restart(t, "CATALOG_CACHE_PRODUCT_SOFT_TTL=2s", "CATALOG_CACHE_PRODUCT_HARD_TTL=1m",
			"CATALOG_CACHE_INVALIDATE_INTERVAL=1h", "CATALOG_CACHE_FILL_TIMEOUT=7s")
		if err := rdb.Del(t.Context(), "catalog:products").Err(); err != nil {
			t.Fatal(err)
		}
		waitForPrice(t, gateway.URL, "milk", 2500)
		pgExec(t, pool, `UPDATE catalog.products SET selling_price = 2000 WHERE id = 'milk'`)
		waitForPrice(t, gateway.URL, "milk", 2500) // Fresh: still cached.

		tx, err := pool.Begin(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(t.Context())
		if _, err := tx.Exec(t.Context(), `LOCK TABLE catalog.products IN ACCESS EXCLUSIVE MODE`); err != nil {
			t.Fatal(err)
		}
		// Past the soft lifetime the refresh blocks on the lock, so an answer
		// can only be the cached one.
		Eventually(t, 6*time.Second, func() bool {
			var waiting int
			if price(t, gateway.URL, "milk") != 2500 {
				t.Fatal("a soft-expired entry must still be served")
			}
			if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM pg_stat_activity
				WHERE wait_event_type = 'Lock' AND query LIKE '%name: ListActiveProducts %'`).Scan(&waiting); err != nil {
				t.Fatal(err)
			}
			return waiting == 1
		})
		if got := price(t, gateway.URL, "milk"); got != 2500 {
			t.Fatalf("price %d while the refresh is blocked", got)
		}
		if err := tx.Rollback(t.Context()); err != nil {
			t.Fatal(err)
		}
		waitForPrice(t, gateway.URL, "milk", 2000)
	})
}

func TestCatalogCacheOutages(t *testing.T) {
	s := NewStack(t)
	rdb := testRedis(t, s)
	inventory := s.Start(t, "inventory", InternalAuthEnv()...)
	catalog := s.Start(t, "catalog", append(InternalAuthEnv(), noHealthExpiry)...)
	gateway := s.Start(t, "gateway", append(InternalAuthEnv(), "EVAL_ENABLED=true",
		"INVENTORY_URL="+inventory.URL, "CATALOG_URL="+catalog.URL)...)
	EvalSetup(t, gateway.URL, cacheStore, "milk", 6, 1)
	WaitForAvailability(t, gateway.URL, cacheStore, "milk", "IN_STOCK", 0)
	inventory.Kill(t)

	s.KillDependency(t, "redis")
	WaitForAvailability(t, gateway.URL, cacheStore, "milk", "IN_STOCK", 0)
	publishStock(t, s, stockPayload(t, cacheStore, "milk", 100, 2))
	WaitForAvailability(t, gateway.URL, cacheStore, "milk", "LOW_STOCK", 2)
	s.RestartDependency(t, "redis")
	Eventually(t, 15*time.Second, func() bool {
		WaitForAvailability(t, gateway.URL, cacheStore, "milk", "LOW_STOCK", 2)
		return cachedVersion(t, rdb, "milk") == 100
	})

	categories := func() int {
		status, _ := slowGet(gateway.URL + "/api/categories")
		return status
	}
	if status := categories(); status != http.StatusOK {
		t.Fatalf("categories: HTTP %d", status)
	}
	WaitForAvailability(t, gateway.URL, cacheStore, "milk", "LOW_STOCK", 2)
	s.KillDependency(t, "postgres")
	WaitForAvailability(t, gateway.URL, cacheStore, "milk", "LOW_STOCK", 2)
	Eventually(t, 15*time.Second, func() bool {
		status, _, err := getStoreListing(t, gateway.URL, cacheStore, "")
		return err == nil && status == http.StatusServiceUnavailable
	})
	if status := categories(); status != http.StatusOK {
		t.Fatalf("categories are within their hard lifetime: HTTP %d", status)
	}
	s.RestartDependency(t, "postgres")
	WaitForAvailability(t, gateway.URL, cacheStore, "milk", "LOW_STOCK", 2)
	if logs := catalog.Logs(t); !bytes.Contains(logs, []byte(`"circuit breaker changed state"`)) {
		t.Fatal("the Redis breaker never opened")
	}
}

func testRedis(t *testing.T, s *Stack) *goredis.Client {
	t.Helper()
	rdb, err := redis.Open(t.Context(), s.RedisURL, 2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { rdb.Close() })
	return rdb
}

func testPool(t *testing.T, s *Stack) *pgxpool.Pool {
	t.Helper()
	pool, err := postgres.Open(t.Context(), s.DatabaseURL, 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// slowGet reads url with a long deadline. Status 0 means no answer.
func slowGet(url string) (int, []byte) {
	resp, err := (&http.Client{Timeout: 30 * time.Second}).Get(url)
	if err != nil {
		return 0, nil
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, nil
	}
	return resp.StatusCode, body
}

func cachedVersion(t *testing.T, rdb *goredis.Client, product string) int64 {
	t.Helper()
	var entry struct {
		Version int64 `json:"version"`
	}
	// A missing field or an unreachable Redis reads as version 0.
	_ = json.Unmarshal([]byte(rdb.HGet(t.Context(), cacheStockKey, product).Val()), &entry)
	return entry.Version
}

func fieldTTL(t *testing.T, rdb *goredis.Client, product string) time.Duration {
	t.Helper()
	ttls, err := rdb.HPTTL(t.Context(), cacheStockKey, product).Result()
	if err != nil || len(ttls) != 1 || ttls[0] < 0 {
		t.Fatalf("lifetime of %s: %v, %v", product, ttls, err)
	}
	return time.Duration(ttls[0]) * time.Millisecond
}

func commandCalls(t *testing.T, rdb *goredis.Client, command string) int {
	t.Helper()
	info, err := rdb.Info(t.Context(), "commandstats").Result()
	if err != nil {
		t.Fatal(err)
	}
	_, rest, _ := strings.Cut(info, "cmdstat_"+command+":calls=")
	count, _, _ := strings.Cut(rest, ",")
	n, _ := strconv.Atoi(count)
	return n
}

func price(t *testing.T, gateway, product string) int64 {
	t.Helper()
	status, body := slowGet(gateway + "/api/stores/" + cacheStore + "/products")
	var listing struct {
		Products []struct {
			ID           string `json:"id"`
			SellingPrice int64  `json:"selling_price"`
		} `json:"products"`
	}
	if status != http.StatusOK || json.Unmarshal(body, &listing) != nil {
		return -1
	}
	for _, p := range listing.Products {
		if p.ID == product {
			return p.SellingPrice
		}
	}
	return -1
}

func waitForPrice(t *testing.T, gateway, product string, want int64) {
	t.Helper()
	Eventually(t, 8*time.Second, func() bool { return price(t, gateway, product) == want })
}
