package integration

import (
	"strings"
	"testing"
	"time"

	"blinkut/internal/postgres"

	"github.com/jackc/pgx/v5/pgxpool"
)

// TestSeedCommand checks what an operator sees of the Stock Release loader:
// the brief's scale in batches, and a rerun that adds no stock and moves no
// version backwards.
func TestSeedCommand(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	pool, err := postgres.Open(t.Context(), s.DatabaseURL, 2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	t.Run("the sale is loaded in batches", func(t *testing.T) {
		out := mustRunCommand(t, s, "seed")
		for _, want := range []string{
			"stores 500 (500 new)", "localities 10 (10 new)", "categories 5 (5 new)",
			"products 20 (20 new, 10 flash)", "stock rows 10000 (10000 new)", "units 50000, batches 20",
		} {
			if !strings.Contains(out, want) {
				t.Fatalf("seed summary misses %q: %s", want, out)
			}
		}
		state := seedStateOf(t, pool)
		if state.stores != 500 || state.localities != 10 || state.categories != 5 ||
			state.products != 20 || state.flash != 10 {
			t.Fatalf("seeded catalog: %+v", state)
		}
		if state.stockRows != 10000 || state.units != 50000 || state.maxStockVersion != 1 ||
			state.stockEvents != 10000 || state.productEvents != 20 || state.priceVersions != 20 {
			t.Fatalf("seeded stock: %+v", state)
		}
	})

	t.Run("rerunning adds no stock and moves no version backwards", func(t *testing.T) {
		before := seedStateOf(t, pool)
		out := mustRunCommand(t, s, "seed")
		for _, want := range []string{
			"stores 500 (0 new)", "localities 10 (0 new)", "categories 5 (0 new)",
			"products 20 (0 new, 10 flash)", "stock rows 10000 (0 new)", "units 50000, batches 20",
		} {
			if !strings.Contains(out, want) {
				t.Fatalf("rerun summary misses %q: %s", want, out)
			}
		}
		if after := seedStateOf(t, pool); after != before {
			t.Fatalf("rerun changed the sale:\nbefore %+v\nafter  %+v", before, after)
		}
	})

	t.Run("an invalid store radius is rejected", func(t *testing.T) {
		out, err := runCommand(t, s, "seed", "-radius", "20000")
		if err == nil || !strings.Contains(out, "invalid store radius 20000") {
			t.Fatalf("want rejected radius, got %v: %s", err, out)
		}
	})
}

// TestSeededStockIsReservable loads a small sale and shops it, proving the
// seeded products and stock reach Inventory and Catalog through their
// events.
func TestSeededStockIsReservable(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	sale := StartSale(t, s, 1)
	gw := sale.Gateways[0].URL
	mustRunCommand(t, s, "seed", "-stores", "2", "-products", "2", "-units", "20")

	users := EvalSetup(t, gw, "eval-store", "eval-product", 5, 1)
	Eventually(t, 15*time.Second, func() bool {
		res, err := TryReserve(t.Context(), gw, users[0].Token, "", reserveBody("store-001", "product-01", 2))
		return err == nil && res.Status == 200
	})
	CheckStock(t, sale.Pool, "store-001", "product-01", 5)
	WaitForAvailability(t, gw, "store-001", "product-01", "LOW_STOCK", 3)
}

type seedState struct {
	stores, localities, categories, products, flash int64
	priceVersions                                   int64
	stockRows, units, maxStockVersion               int64
	stockEvents, productEvents                      int64
}

func seedStateOf(t *testing.T, pool *pgxpool.Pool) seedState {
	t.Helper()
	var s seedState
	if err := pool.QueryRow(t.Context(), `
		SELECT (SELECT count(*) FROM catalog.stores),
		       (SELECT count(*) FROM catalog.localities),
		       (SELECT count(*) FROM catalog.categories),
		       (SELECT count(*) FROM catalog.products),
		       (SELECT count(*) FROM catalog.products WHERE is_flash_sale),
		       (SELECT COALESCE(sum(price_version), 0) FROM catalog.products),
		       (SELECT count(*) FROM inventory.stocks),
		       (SELECT COALESCE(sum(total_stocked), 0) FROM inventory.stocks),
		       (SELECT COALESCE(max(version), 0) FROM inventory.stocks),
		       (SELECT count(*) FROM inventory.outbox_events WHERE event_type = 'StockInitialized'),
		       (SELECT count(*) FROM catalog.outbox_events WHERE event_type = 'ProductUpdated')`,
	).Scan(&s.stores, &s.localities, &s.categories, &s.products, &s.flash, &s.priceVersions,
		&s.stockRows, &s.units, &s.maxStockVersion, &s.stockEvents, &s.productEvents); err != nil {
		t.Fatal(err)
	}
	return s
}
