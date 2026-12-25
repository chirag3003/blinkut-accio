package integration

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"slices"
	"testing"
	"time"

	"blinkut/internal/auth"
	"blinkut/internal/geodiscovery"
	"blinkut/internal/postgres"
	redisclient "blinkut/internal/redis"

	"github.com/redis/go-redis/v9"
)

func TestGuestLocationSelection(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	mustRunCommand(t, s, "seed", "-stores", "1", "-products", "1", "-units", "5")
	catalog := s.Start(t, "catalog")
	gateway := s.Start(t, "gateway", "CATALOG_URL="+catalog.URL)

	status, body := getDiscovery(t, gateway.URL, "/api/locations")
	if status != http.StatusOK {
		t.Fatalf("localities: HTTP %d: %s", status, body)
	}
	validateOpenAPIResponse(t, "/api/locations", http.MethodGet, status, string(body))
	var locations struct {
		Locations []struct {
			ID        string  `json:"id"`
			Name      string  `json:"name"`
			City      string  `json:"city"`
			Latitude  float64 `json:"latitude"`
			Longitude float64 `json:"longitude"`
		} `json:"locations"`
	}
	if err := json.Unmarshal(body, &locations); err != nil {
		t.Fatal(err)
	}
	if len(locations.Locations) != 10 || locations.Locations[0].Name != "Banashankari" {
		t.Fatalf("want 10 localities ordered by name: %s", body)
	}

	for _, query := range []string{"", "?lat=0", "?lng=0", "?lat=NaN&lng=0", "?lat=0&lng=Inf", "?lat=85.1&lng=0", "?lat=0&lng=-181"} {
		status, body := getDiscovery(t, gateway.URL, "/api/products"+query)
		if status != http.StatusBadRequest {
			t.Fatalf("coordinate query %q: HTTP %d: %s", query, status, body)
		}
		validateOpenAPIResponse(t, "/api/products", http.MethodGet, status, string(body))
	}

	status, body = getDiscovery(t, gateway.URL, "/api/products?lat=0&lng=0")
	assertUnserviceable(t, status, body)
	validateOpenAPIResponse(t, "/api/products", http.MethodGet, status, string(body))
}

func getDiscovery(t *testing.T, gateway, path string) (int, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, gateway+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := (&http.Client{Timeout: 4 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, body
}

func TestDiscoveryCandidateOrdering(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	rdb := discoveryRedis(t, s)
	// Flow 02's four-store example. Redis takes longitude first.
	if err := rdb.Do(t.Context(), "GEOADD", geodiscovery.StoresKey,
		77.6000, 12.9800, "s1", 77.6100, 12.9900, "s2", 77.6300, 12.9700, "s3", 77.6400, 12.9500, "s4").Err(); err != nil {
		t.Fatal(err)
	}
	if err := rdb.HSet(t.Context(), geodiscovery.MetadataKey,
		"s1", `{"radius":3000,"active":true}`, "s2", `{"radius":2000,"active":true}`,
		"s3", `{"radius":5000,"active":false}`, "s4", `{"radius":7000,"active":true}`).Err(); err != nil {
		t.Fatal(err)
	}
	finder := geodiscovery.New(rdb, 10000)
	candidates, err := finder.Candidates(t.Context(), geodiscovery.Coordinate{Latitude: 12.9716, Longitude: 77.5946})
	if err != nil || !slices.Equal(candidateIDs(candidates), []string{"s1", "s4"}) {
		t.Fatalf("Flow 02 example: %+v, %v", candidates, err)
	}
	if candidates[0].RadiusM != 3000 || candidates[1].RadiusM != 7000 {
		t.Fatalf("candidates must retain their radius: %+v", candidates)
	}

	// Co-located stores tie exactly. Use the decoded GEO point as the
	// customer location so these zero-radius stores are exactly on their boundary.
	if err := rdb.Do(t.Context(), "GEOADD", geodiscovery.StoresKey, 0, 0, "z", 0, 0, "a").Err(); err != nil {
		t.Fatal(err)
	}
	if err := rdb.HSet(t.Context(), geodiscovery.MetadataKey, "z", `{"radius":0,"active":true}`,
		"a", `{"radius":0,"active":true}`).Err(); err != nil {
		t.Fatal(err)
	}
	positions, err := rdb.GeoPos(t.Context(), geodiscovery.StoresKey, "z").Result()
	if err != nil {
		t.Fatal(err)
	}
	at := geodiscovery.Coordinate{Latitude: positions[0].Latitude, Longitude: positions[0].Longitude}
	candidates, err = finder.Candidates(t.Context(), at)
	if err != nil || !slices.Equal(candidateIDs(candidates), []string{"a", "z"}) {
		t.Fatalf("radius boundary ordered by store ID: %+v, %v", candidates, err)
	}
}

func TestNearbyProductsUseNearestInStockStore(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	pool, err := postgres.Open(t.Context(), s.DatabaseURL, 2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	mustRunCommand(t, s, "seed", "-stores", "1", "-products", "3", "-units", "3")
	if _, err := pool.Exec(t.Context(), `
		INSERT INTO catalog.stores (id, name, latitude, longitude, service_radius_m, is_active, is_evaluation)
		VALUES
			('s1', 'Near', 12.9800, 77.6000, 3000, true, false),
			('s2', 'Out of range', 12.9900, 77.6100, 2000, true, false),
			('s3', 'Inactive', 12.9700, 77.6300, 5000, false, false),
			('s4', 'Further', 12.9500, 77.6400, 7000, true, false),
			('eval', 'Evaluation', 12.9716, 77.5946, 3000, true, true);

		INSERT INTO catalog.stores (id, name, latitude, longitude, service_radius_m)
		SELECT 'other-' || n, 'No stock', 12.9716, 77.5946, 3000 FROM generate_series(1, 120) n;
	`); err != nil {
		t.Fatal(err)
	}
	sale := StartSale(t, s, 1)
	gateway := sale.Gateways[0]
	EvalSetup(t, gateway.URL, "s1", "product-01", 2, 1)
	EvalSetup(t, gateway.URL, "s4", "product-01", 5, 1)
	EvalSetup(t, gateway.URL, "s1", "product-02", 0, 1)
	EvalSetup(t, gateway.URL, "s4", "product-02", 6, 1)
	EvalSetup(t, gateway.URL, "s2", "product-02", 10, 1)
	EvalSetup(t, gateway.URL, "s3", "product-02", 10, 1)
	EvalSetup(t, gateway.URL, "eval", "product-02", 10, 1)
	EvalSetup(t, gateway.URL, "s1", "product-03", 0, 1)
	WaitForAvailability(t, gateway.URL, "s1", "product-01", "LOW_STOCK", 2)
	WaitForAvailability(t, gateway.URL, "s2", "product-02", "IN_STOCK", 0)
	WaitForAvailability(t, gateway.URL, "s4", "product-01", "LOW_STOCK", 5)
	WaitForAvailability(t, gateway.URL, "s4", "product-02", "IN_STOCK", 0)
	WaitForAvailability(t, gateway.URL, "eval", "product-02", "IN_STOCK", 0)
	WaitForAvailability(t, gateway.URL, "s1", "product-03", "OUT_OF_STOCK", 0)

	const nearby = "/api/products?lat=12.9716&lng=77.5946"
	status, body := getDiscovery(t, gateway.URL, nearby)
	if status != http.StatusOK {
		t.Fatalf("nearby listing: HTTP %d: %s", status, body)
	}
	validateOpenAPIResponse(t, "/api/products", http.MethodGet, status, string(body))
	var listing struct {
		Serviceable bool `json:"serviceable"`
		Products    []struct {
			ID           string  `json:"id"`
			StoreID      *string `json:"store_id"`
			Availability string  `json:"availability"`
			RemainingQty *int64  `json:"remaining_qty"`
		} `json:"products"`
	}
	if err := json.Unmarshal(body, &listing); err != nil {
		t.Fatal(err)
	}
	if !listing.Serviceable || len(listing.Products) != 3 {
		t.Fatalf("want serviceable listing with three products: %s", body)
	}
	byID := map[string]int{}
	for i, product := range listing.Products {
		byID[product.ID] = i
	}
	milk, butter, curd := listing.Products[byID["product-01"]], listing.Products[byID["product-02"]], listing.Products[byID["product-03"]]
	if len(byID) != 3 || milk.ID != "product-01" || butter.ID != "product-02" || curd.ID != "product-03" ||
		milk.StoreID == nil || *milk.StoreID != "s1" || milk.Availability != "LOW_STOCK" || milk.RemainingQty == nil || *milk.RemainingQty != 2 ||
		butter.StoreID == nil || *butter.StoreID != "s4" || butter.Availability != "IN_STOCK" || butter.RemainingQty != nil ||
		curd.StoreID != nil || curd.Availability != "OUT_OF_STOCK" || curd.RemainingQty != nil {
		t.Fatalf("unexpected suggestions or quantities: %s", body)
	}

	status, body = getDiscovery(t, gateway.URL, nearby+"&in_stock=true&search=A&limit=1&sort=price_desc")
	var page storeProducts
	if err := json.Unmarshal(body, &page); status != http.StatusOK || err != nil || len(page.Products) != 1 ||
		page.Products[0].ID != "product-02" || page.Pagination == nil || page.Pagination.Total != 2 || page.Pagination.TotalPages != 2 {
		t.Fatalf("filter and sort before pagination: HTTP %d: %s", status, body)
	}

	// Choosing a locality lists the same catalog as a GPS fix some metres away.
	var localities struct {
		Locations []struct {
			Name                string
			Latitude, Longitude float64
		}
	}
	if status, body = getDiscovery(t, gateway.URL, "/api/locations"); json.Unmarshal(body, &localities) != nil {
		t.Fatalf("localities: HTTP %d: %s", status, body)
	}
	for _, at := range localities.Locations {
		if at.Name != "Koramangala" { // Only the further store serves it.
			continue
		}
		near := func(offset float64) (listing storeProducts) {
			path := fmt.Sprintf("/api/products?lat=%f&lng=%f", at.Latitude+offset, at.Longitude+offset)
			status, body := getDiscovery(t, gateway.URL, path)
			if err := json.Unmarshal(body, &listing); status != http.StatusOK || err != nil {
				t.Fatalf("%s: HTTP %d: %s", path, status, body)
			}
			return listing
		}
		chosen, gps := near(0), near(0.0001)
		if len(chosen.Products) != 2 || chosen.Products[0].StoreID != "s4" || !reflect.DeepEqual(chosen, gps) {
			t.Fatalf("the locality lists %+v, GPS lists %+v", chosen, gps)
		}
		return
	}
	t.Fatalf("Koramangala is missing: %+v", localities)
}

func TestLocationIndexRecovers(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	rdb := discoveryRedis(t, s)
	// Disable revision checks after startup so each detected miss has to
	// recover through the browse request, rather than racing the ticker.
	catalog := s.Start(t, "catalog", "GEO_REVISION_INTERVAL=1h", "PROXY_TIMEOUT=1s")
	gateway := s.Start(t, "gateway", "CATALOG_URL="+catalog.URL, "RATE_LIMIT_STORE_TIMEOUT=100ms")
	const nearby = "/api/products?lat=12.9266&lng=77.5496" // Seed's first store.
	status, body := getDiscovery(t, gateway.URL, nearby)
	assertUnserviceable(t, status, body)

	mustRunCommand(t, s, "seed", "-stores", "1", "-products", "1", "-units", "1")
	catalog.Restart(t)
	gateway.Restart(t)
	waitForServiceability(t, gateway.URL, nearby, true)

	for _, breakIndex := range []func() error{
		func() error {
			return rdb.HSet(t.Context(), geodiscovery.MetadataKey, "store-001", `{"radius":3000}`).Err()
		},
		func() error { return rdb.Del(t.Context(), geodiscovery.StoresKey).Err() },
		func() error { return rdb.Del(t.Context(), geodiscovery.MetadataKey).Err() },
	} {
		if err := breakIndex(); err != nil {
			t.Fatal(err)
		}
		status, body := getDiscovery(t, gateway.URL, nearby)
		if status != http.StatusServiceUnavailable {
			t.Fatalf("broken index: HTTP %d: %s", status, body)
		}
		validateOpenAPIResponse(t, "/api/products", http.MethodGet, status, string(body))
		waitForServiceability(t, gateway.URL, nearby, true)
	}

	s.KillDependency(t, "redis")
	status, body = getDiscovery(t, gateway.URL, nearby)
	if status != http.StatusServiceUnavailable {
		t.Fatalf("Redis down: HTTP %d: %s", status, body)
	}
	s.RestartDependency(t, "redis")
	waitForServiceability(t, gateway.URL, nearby, true)
}

func TestReseedingRefreshesRunningCatalog(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	catalog := s.Start(t, "catalog", "GEO_REVISION_INTERVAL=50ms")
	gateway := s.Start(t, "gateway", "CATALOG_URL="+catalog.URL)
	const nearby = "/api/products?lat=12.9266&lng=77.5496"
	waitForServiceability(t, gateway.URL, nearby, false)
	mustRunCommand(t, s, "seed", "-stores", "1", "-products", "1", "-units", "1")
	waitForServiceability(t, gateway.URL, nearby, true)
}

func TestExpiredDiscoveryRebuilderCannotPublish(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	rdb := discoveryRedis(t, s)
	pool, err := postgres.Open(t.Context(), s.DatabaseURL, 3)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	mustRunCommand(t, s, "seed", "-stores", "1", "-products", "1", "-units", "1")
	old := s.Start(t, "catalog", append(InternalAuthEnv(), "GEO_REVISION_INTERVAL=1h")...)
	standby := s.Start(t, "catalog", append(InternalAuthEnv(), "GEO_REVISION_INTERVAL=1h")...)
	finder := geodiscovery.New(rdb, 10000)
	at := geodiscovery.Coordinate{Latitude: 12.9266, Longitude: 77.5496}
	const lease = "lock:geo:rebuild"

	// Block only the snapshot read, after the rebuilder has taken the lease.
	unblock := lockInTx(t, pool, "LOCK TABLE catalog.stores IN ACCESS EXCLUSIVE MODE")
	requestIndexRebuild(t, old.URL, false, http.StatusUnauthorized)
	requestIndexRebuild(t, old.URL, true, http.StatusAccepted)
	waitForBlocked(t, pool, "ListIndexedStores", 1)
	candidates, err := finder.Candidates(t.Context(), at)
	if err != nil || !slices.Equal(candidateIDs(candidates), []string{"store-001"}) {
		t.Fatalf("last complete snapshot should remain readable during rebuild: %+v, %v", candidates, err)
	}

	// Fast-forward expiration, then stand in for a successor that owns the
	// lease. The resumed writer must neither publish nor release its lock.
	if changed, err := rdb.PExpire(t.Context(), lease, time.Millisecond).Result(); err != nil || !changed {
		t.Fatalf("expire blocked writer's lease: %t, %v", changed, err)
	}
	Eventually(t, 2*time.Second, func() bool {
		acquired, err := rdb.SetNX(t.Context(), lease, "successor", 30*time.Second).Result()
		return err == nil && acquired
	})
	unblock()
	Eventually(t, 2*time.Second, func() bool {
		return bytes.Contains(old.Logs(t), []byte("store index lease expired or staged keys are incomplete"))
	})
	if value, err := rdb.Get(t.Context(), lease).Result(); err != nil || value != "successor" {
		t.Fatalf("expired writer removed another replica's lease: %q, %v", value, err)
	}
	if _, err := rdb.Del(t.Context(), lease).Result(); err != nil {
		t.Fatal(err)
	}

	// A real crash during the same blocked read also leaves the last good pair
	// live. The standby only publishes after that crashed owner's lease expires.
	unblock = lockInTx(t, pool, "LOCK TABLE catalog.stores IN ACCESS EXCLUSIVE MODE")
	requestIndexRebuild(t, old.URL, true, http.StatusAccepted)
	waitForBlocked(t, pool, "ListIndexedStores", 1)
	old.Kill(t)
	unblock()
	mustRunCommand(t, s, "seed", "-stores", "2", "-products", "1", "-units", "2", "-radius", "9000")
	requestIndexRebuild(t, standby.URL, true, http.StatusAccepted)
	candidates, err = finder.Candidates(t.Context(), at)
	if err != nil || !slices.Equal(candidateIDs(candidates), []string{"store-001"}) {
		t.Fatalf("crash should leave the last complete snapshot live: %+v, %v", candidates, err)
	}
	if changed, err := rdb.PExpire(t.Context(), lease, time.Millisecond).Result(); err != nil || !changed {
		t.Fatalf("expire crashed writer's lease: %t, %v", changed, err)
	}

	Eventually(t, 5*time.Second, func() bool {
		requestIndexRebuild(t, standby.URL, true, http.StatusAccepted)
		candidates, err := finder.Candidates(t.Context(), at)
		if ids := candidateIDs(candidates); err != nil || (len(ids) != 1 && len(ids) != 2) {
			t.Fatalf("reader observed a partial index during publish: %v, %v", ids, err)
		}
		return slices.Equal(candidateIDs(candidates), []string{"store-001", "store-002"})
	})
}

func requestIndexRebuild(t *testing.T, catalog string, authenticated bool, want int) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, catalog+"/internal/geo/rebuild", nil)
	if err != nil {
		t.Fatal(err)
	}
	if authenticated {
		auth.SetInternalHeaders(req, "inventory", DefaultInventorySecret)
	}
	resp, err := (&http.Client{Timeout: time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != want {
		t.Fatalf("request index rebuild: HTTP %d, want %d", resp.StatusCode, want)
	}
}

func waitForServiceability(t *testing.T, gateway, path string, want bool) {
	t.Helper()
	var last string
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("last reply while waiting for serviceable=%t: %s", want, last)
		}
	})
	Eventually(t, 6*time.Second, func() bool {
		status, body := getDiscovery(t, gateway, path)
		last = fmt.Sprintf("HTTP %d: %s", status, body)
		var listing struct {
			Serviceable *bool `json:"serviceable"`
		}
		return status == http.StatusOK && json.Unmarshal(body, &listing) == nil &&
			listing.Serviceable != nil && *listing.Serviceable == want
	})
}

func assertUnserviceable(t *testing.T, status int, body []byte) {
	t.Helper()
	var listing struct {
		Serviceable *bool             `json:"serviceable"`
		Products    []json.RawMessage `json:"products"`
	}
	if status != http.StatusOK || json.Unmarshal(body, &listing) != nil ||
		listing.Serviceable == nil || *listing.Serviceable || listing.Products == nil || len(listing.Products) != 0 {
		t.Fatalf("want HTTP 200 with no serviceable stores and an empty products array, got HTTP %d: %s", status, body)
	}
}

func discoveryRedis(t *testing.T, s *Stack) *redis.Client {
	t.Helper()
	rdb, err := redisclient.Open(t.Context(), s.RedisURL, 2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { rdb.Close() })
	return rdb
}

func candidateIDs(candidates []geodiscovery.Candidate) []string {
	ids := make([]string, 0, len(candidates))
	for _, candidate := range candidates {
		ids = append(ids, candidate.StoreID)
	}
	return ids
}
