package integration

import (
	"context"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"slices"
	"testing"
	"time"
)

// readinessBound is the default READINESS_TIMEOUT with room for one request.
const readinessBound = 4 * time.Second

type readiness struct {
	Code       int
	Status     string            `json:"status"`
	Components map[string]string `json:"components"`
}

// readyz asks one replica directly, as deployment does (Flow 09 §9.10).
func readyz(t *testing.T, p *Process) readiness {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, p.URL+"/readyz", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	// Only a status and component states: no secrets, addresses or errors.
	var fields map[string]json.RawMessage
	r := readiness{Code: resp.StatusCode}
	if json.Unmarshal(raw, &fields) != nil || json.Unmarshal(raw, &r) != nil ||
		!slices.Equal(slices.Sorted(maps.Keys(fields)), []string{"components", "status"}) {
		t.Fatalf("%s /readyz: unexpected body %s", p.name, raw)
	}
	for name, state := range r.Components {
		if state != "up" && state != "down" {
			t.Fatalf("%s /readyz: component %s is %q", p.name, name, state)
		}
	}
	if want := map[int]string{200: "ready", 503: "not_ready"}[r.Code]; want == "" || r.Status != want {
		t.Fatalf("%s /readyz: HTTP %d with status %q", p.name, r.Code, r.Status)
	}
	return r
}

// awaitReadiness waits until a replica answers code with the given components.
func awaitReadiness(t *testing.T, p *Process, code int, components map[string]string) {
	t.Helper()
	var last readiness
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	for {
		last = readyz(t, p)
		matches := last.Code == code
		for name, state := range components {
			matches = matches && last.Components[name] == state
		}
		if matches {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("%s /readyz: HTTP %d %v, want HTTP %d with %v", p.name, last.Code, last.Components, code, components)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// TestReadiness stops, hangs and restores dependencies and checks that each
// replica's readiness follows Flow 09 §9.10 while liveness stays 200.
func TestReadiness(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	cs := StartCheckout(t, s, 1)
	gateway, catalog, inventory, checkout := cs.Gateways[0], cs.Catalog, cs.Inventory, cs.Checkouts[0]
	all := []*Process{gateway, catalog, inventory, checkout}
	alive := func() {
		t.Helper()
		for _, p := range all {
			if code := getStatus(t, p.URL+"/healthz"); code != http.StatusOK {
				t.Fatalf("%s /healthz: HTTP %d", p.name, code)
			}
		}
	}
	allReady := func() {
		t.Helper()
		awaitReadiness(t, gateway, 200, map[string]string{"signing_keys": "up", "auth_database": "up", "session_store": "up"})
		awaitReadiness(t, catalog, 200, map[string]string{"database": "up"})
		awaitReadiness(t, inventory, 200, map[string]string{"database": "up", "pricing_projection": "up", "redis": "up"})
		awaitReadiness(t, checkout, 200, map[string]string{"database": "up", "payment_processing": "up"})
	}

	t.Run("inventory waits for its pricing projection", func(t *testing.T) {
		awaitReadiness(t, inventory, 503, map[string]string{"database": "up", "pricing_projection": "down"})
		mustRunCommand(t, s, "seed", "-stores", "1", "-products", "2", "-units", "10")
		allReady()
		// The Gateway reports itself alone.
		if got := slices.Sorted(maps.Keys(readyz(t, gateway).Components)); !slices.Equal(got, []string{"auth_database", "session_store", "signing_keys"}) {
			t.Fatalf("gateway components: %v", got)
		}
	})

	categories := func() int { return getStatus(t, catalog.URL+"/api/categories") }
	t.Run("catalog stays ready on cached data without its database", func(t *testing.T) {
		if code := getStatus(t, catalog.URL+"/api/stores/store-001/products"); code != http.StatusOK {
			t.Fatalf("store listing: HTTP %d", code)
		}
		if code := categories(); code != http.StatusOK {
			t.Fatalf("categories: HTTP %d", code)
		}
		awaitReadiness(t, catalog, 200, map[string]string{"database": "up", "cached_catalog": "up"})

		s.KillDependency(t, "postgres")
		awaitReadiness(t, gateway, 503, map[string]string{"auth_database": "down", "session_store": "up"})
		awaitReadiness(t, inventory, 503, map[string]string{"database": "down"})
		awaitReadiness(t, checkout, 503, map[string]string{"database": "down"})
		awaitReadiness(t, catalog, 200, map[string]string{"database": "down", "cached_catalog": "up"})
		alive()
		if code := categories(); code != http.StatusOK { // Flow 03 degradation is kept.
			t.Fatalf("cached categories without the database: HTTP %d", code)
		}

		s.RestartDependency(t, "postgres")
		allReady()
		alive()
	})

	t.Run("a hung database gives 503 in bounded time", func(t *testing.T) {
		// An event published after the restart above may have emptied the cache.
		Eventually(t, 10*time.Second, func() bool {
			categories()
			getStatus(t, catalog.URL+"/api/stores/store-001/products")
			return readyz(t, catalog).Components["cached_catalog"] == "up"
		})
		s.docker(t, "pause", "postgres")
		paused := true
		defer func() {
			if paused {
				s.docker(t, "unpause", "postgres")
			}
		}()
		for _, p := range []*Process{gateway, inventory, checkout} {
			started := time.Now()
			r := readyz(t, p)
			if took := time.Since(started); r.Code != http.StatusServiceUnavailable || took > readinessBound {
				t.Fatalf("%s /readyz with a hung database: HTTP %d after %s", p.name, r.Code, took)
			}
		}
		started := time.Now()
		if r := readyz(t, catalog); r.Code != http.StatusOK || time.Since(started) > readinessBound {
			t.Fatalf("catalog /readyz with a hung database: HTTP %d %v after %s", r.Code, r.Components, time.Since(started))
		}
		alive()
		s.docker(t, "unpause", "postgres")
		paused = false
		allReady()
	})

	t.Run("redis loss is essential to the gateway alone", func(t *testing.T) {
		s.KillDependency(t, "redis")
		awaitReadiness(t, gateway, 503, map[string]string{"auth_database": "up", "session_store": "down"})
		awaitReadiness(t, catalog, 200, map[string]string{"database": "up", "cached_catalog": "down"})
		awaitReadiness(t, inventory, 200, map[string]string{"database": "up", "pricing_projection": "up", "redis": "down"})
		awaitReadiness(t, checkout, 200, nil)
		alive()
		// Redis comes back empty; the Gateway is ready once revocations are rebuilt.
		s.RestartDependency(t, "redis")
		allReady()
	})

	t.Run("the gateway does not report other services", func(t *testing.T) {
		catalog.Stop(t)
		inventory.Stop(t)
		checkout.Stop(t)
		awaitReadiness(t, gateway, 200, nil)
		if code := getStatus(t, gateway.URL+"/healthz"); code != http.StatusOK {
			t.Fatalf("gateway /healthz: HTTP %d", code)
		}
	})
}
