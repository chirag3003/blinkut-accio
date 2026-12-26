package integration

import (
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"
)

const (
	dairyCategory = "21a3ad27-c4b9-41f2-8064-e4951013b79a"
	browseAt      = "lat=12.9716&lng=77.5946"
)

func TestProductBrowsing(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	pool := testPool(t, s)
	mustRunCommand(t, s, "migrate")
	pgExec(t, pool, `
		INSERT INTO catalog.stores (id, name, latitude, longitude, service_radius_m)
		VALUES ('s1', 'Near', 12.9716, 77.5946, 3000);
		INSERT INTO catalog.categories (id, name) VALUES ('`+dairyCategory+`', 'Dairy');
		INSERT INTO catalog.products
			(id, name, brand, description, quantity, unit, mrp, selling_price, category_id, is_flash_sale, is_active)
		VALUES
			('a', 'amul Milk', 'Amul', 'Toned milk', 500, 'ml', 100, 50, '`+dairyCategory+`', true, true),
			('b', 'Bread', 'Amul Bakery', NULL, 1, 'unit', 200, 150, NULL, false, true),
			('c', 'Curd', NULL, NULL, 1, 'unit', 0, 0, '`+dairyCategory+`', false, true),
			('d', 'Dosa batter', 'Fresh', NULL, 1, 'unit', 100, 50, NULL, false, true),
			('e', 'Amul Ghee', 'Amul', NULL, 1, 'unit', 100, 50, NULL, false, true);`)
	sale := StartSale(t, s, 1)
	gateway := sale.Gateways[0].URL
	for product, units := range map[string]int64{"a": 10, "b": 3, "c": 0, "d": 10, "e": 10} {
		EvalSetup(t, gateway, "s1", product, units, 1)
	}
	mustRunCommand(t, s, "update-product", "-product", "e", "-active=false") // Setup refuses it once inactive.
	for product, state := range map[string]string{"a": "IN_STOCK", "c": "OUT_OF_STOCK", "d": "IN_STOCK"} {
		WaitForAvailability(t, gateway, "s1", product, state, 0)
	}
	WaitForAvailability(t, gateway, "s1", "b", "LOW_STOCK", 3)

	routes := map[string]struct{ spec, prefix string }{
		"store":  {"/api/stores/{storeId}/products", "/api/stores/s1/products?"},
		"nearby": {"/api/products", "/api/products?" + browseAt + "&"},
	}
	for name, route := range routes {
		t.Run(name+" listing", func(t *testing.T) {
			for query, want := range map[string]string{
				"":                             "a b c d",
				"search=aMuL":                  "a b",
				"search=MILK":                  "a",
				"category_id=" + dairyCategory: "a c",
				"min_price=50&max_price=150":   "a b d",
				"min_price=150&max_price=150":  "b",
				"flash_sale=true":              "a",
				"flash_sale=false":             "b c d",
				"in_stock=true":                "a b d",
				"in_stock=false":               "c",
				"sort=name_asc":                "a b c d",
				"sort=name_desc":               "d c b a",
				"sort=price_asc":               "c a d b",
				"sort=price_desc":              "b a d c",
				"sort=discount_desc":           "a d b c",
				"in_stock=true&sort=price_asc&limit=2&page=2": "b",
				"limit=100":      "a b c d",
				"page=3&limit=2": "",
			} {
				status, body := getDiscovery(t, gateway, route.prefix+query)
				var page storeProducts
				if err := json.Unmarshal(body, &page); status != http.StatusOK || err != nil {
					t.Fatalf("%q: HTTP %d: %s (%v)", query, status, body, err)
				}
				validateOpenAPIResponse(t, route.spec, http.MethodGet, status, string(body))
				ids := make([]string, len(page.Products))
				for i, product := range page.Products {
					ids[i] = product.ID
				}
				if got := strings.Join(ids, " "); got != want {
					t.Errorf("%q: products %q, want %q", query, got, want)
				}
				if strings.Contains(query, "page=2") && (page.Pagination == nil || page.Pagination.Total != 3 || page.Pagination.TotalPages != 2) {
					t.Errorf("%q: totals must follow the stock filter: %s", query, body)
				}
			}
			for _, query := range []string{
				"category_id=dairy", "min_price=-1", "max_price=1.5", "min_price=100&max_price=99",
				"flash_sale=maybe", "in_stock=", "sort=price", "page=0", "limit=0", "limit=101",
			} {
				status, body := getDiscovery(t, gateway, route.prefix+query)
				if status != http.StatusBadRequest {
					t.Errorf("%q: HTTP %d, want 400: %s", query, status, body)
				}
			}
		})
	}

	t.Run("product details", func(t *testing.T) {
		const spec = "/api/products/{id}"
		get := func(path string, want int) map[string]any {
			t.Helper()
			status, body := getDiscovery(t, gateway, path)
			if status != want {
				t.Fatalf("%s: HTTP %d, want %d: %s", path, status, want, body)
			}
			validateOpenAPIResponse(t, spec, http.MethodGet, status, string(body))
			var out map[string]any
			if err := json.Unmarshal(body, &out); err != nil {
				t.Fatalf("%s: %v: %s", path, err, body)
			}
			return out
		}
		keys := []string{"serviceable", "availability", "remaining_qty", "store_id"}
		// location lists the availability fields as JSON; absent ones are left out.
		location := func(product map[string]any) string {
			found := map[string]any{}
			for _, key := range keys {
				if value, ok := product[key]; ok {
					found[key] = value
				}
			}
			encoded, _ := json.Marshal(found)
			return string(encoded)
		}
		milk := get("/api/products/a", http.StatusOK)
		if milk["name"] != "amul Milk" || milk["description"] != "Toned milk" || location(milk) != `{}` {
			t.Errorf("details without coordinates: %v", milk)
		}
		for path, want := range map[string]string{
			"/api/products/a?" + browseAt: `{"availability":"IN_STOCK","serviceable":true,"store_id":"s1"}`,
			"/api/products/b?" + browseAt: `{"availability":"LOW_STOCK","remaining_qty":3,"serviceable":true,"store_id":"s1"}`,
			"/api/products/c?" + browseAt: `{"availability":"OUT_OF_STOCK","serviceable":true,"store_id":null}`,
			"/api/products/a?lat=0&lng=0": `{"serviceable":false,"store_id":null}`,
		} {
			if got := location(get(path, http.StatusOK)); got != want {
				t.Errorf("%s: %s, want %s", path, got, want)
			}
		}
		get("/api/products/e", http.StatusNotFound)
		get("/api/products/e?"+browseAt, http.StatusNotFound)
		get("/api/products/missing", http.StatusNotFound)
		for _, query := range []string{"?lat=12.9716", "?lng=77.5946", "?lat=91&lng=0", "?lat=x&lng=0"} {
			get("/api/products/a"+query, http.StatusBadRequest)
		}
		EvalSetup(t, gateway, "s1", "half/%milk", 1, 1)
		// New products reach the cached set just after the change commits.
		Eventually(t, 6*time.Second, func() bool {
			status, _ := getDiscovery(t, gateway, "/api/products/"+url.PathEscape("half/%milk"))
			return status == http.StatusOK
		})
		if id := get("/api/products/half%2F%25milk", http.StatusOK)["id"]; id != "half/%milk" {
			t.Error("encoded product ID was not decoded")
		}
	})
}

// The nearby listing reads the caches, so it outlives PostgreSQL for as long
// as they last.
func TestNearbyProductsAreCached(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	pgExec(t, testPool(t, s), `
		INSERT INTO catalog.stores (id, name, latitude, longitude, service_radius_m) VALUES
			('s1', 'Near', 12.9716, 77.5946, 3000), ('s4', 'Further', 12.9500, 77.6400, 7000)`)
	sale := StartSale(t, s, 1)
	sale.Catalog.Restart(t, noHealthExpiry, "CATALOG_CACHE_STOCK_TTL_MIN=60s", "CATALOG_CACHE_STOCK_TTL_MAX=61s")
	sale.Gateways[0].Restart(t)
	gateway := sale.Gateways[0].URL
	EvalSetup(t, gateway, "s1", "milk", 0, 1)
	EvalSetup(t, gateway, "s4", "milk", 3, 1)
	EvalSetup(t, gateway, "s1", "bread", 9, 1)
	WaitForAvailability(t, gateway, "s4", "milk", "LOW_STOCK", 3)
	WaitForAvailability(t, gateway, "s1", "bread", "IN_STOCK", 0)

	const nearby = "/api/products?" + browseAt
	status, warm := getDiscovery(t, gateway, nearby)
	if status != http.StatusOK || !strings.Contains(string(warm), `"store_id":"s4"`) || !strings.Contains(string(warm), `"store_id":"s1"`) {
		t.Fatalf("HTTP %d: %s", status, warm)
	}
	s.KillDependency(t, "postgres")
	status, cached := getDiscovery(t, gateway, nearby)
	if status != http.StatusOK || string(cached) != string(warm) {
		t.Fatalf("without PostgreSQL: HTTP %d: %s, want %s", status, cached, warm)
	}
}
