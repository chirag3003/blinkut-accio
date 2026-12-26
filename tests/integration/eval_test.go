package integration

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"blinkut/internal/auth"
	"blinkut/internal/postgres"
	"blinkut/internal/redis"

	"github.com/gofiber/fiber/v3"
	"github.com/google/uuid"
)

func TestEvalAndAuth(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	pool, err := postgres.Open(t.Context(), s.DatabaseURL, 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	rdb, err := redis.Open(t.Context(), s.RedisURL, 2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { rdb.Close() })

	keyAPriv, keyAPub, _ := WriteTestKeyPEM(t, s.dir, "key-a")
	keyBPriv, _, _ := WriteTestKeyPEM(t, s.dir, "key-b")

	catalog := s.Start(t, "catalog", InternalAuthEnv()...)
	inventory := s.Start(t, "inventory", InternalAuthEnv()...)

	gwDisabled := s.Start(t, "gateway", append(InternalAuthEnv(),
		"CATALOG_URL="+catalog.URL,
		"INVENTORY_URL="+inventory.URL,
	)...)

	t.Run("eval route returns 404 when disabled", func(t *testing.T) {
		resp := postJSON(t, gwDisabled.URL+"/api/eval/setup", `{"store_id":"s1","product_id":"p1","stock":10,"users":1}`, nil)
		if resp.StatusCode != 404 {
			t.Fatalf("want 404 when EVAL_ENABLED is off, got %d", resp.StatusCode)
		}
	})
	gwDisabled.Stop(t)

	gateway := s.Start(t, "gateway", append(InternalAuthEnv(),
		"CATALOG_URL="+catalog.URL,
		"INVENTORY_URL="+inventory.URL,
		"EVAL_ENABLED=true",
		"JWT_SIGNING_KEY_ID=key-a",
		"JWT_SIGNING_KEY_FILE="+keyAPriv,
	)...)

	t.Run("input validation rejects bad requests with 400", func(t *testing.T) {
		badBodies := []string{
			`{not json`,
			`{"store_id":"","product_id":"p1","stock":10,"users":1}`,
			`{"store_id":"s1","product_id":"   ","stock":10,"users":1}`,
			`{"store_id":"s1","product_id":"p1","stock":-1,"users":1}`,
			`{"store_id":"s1","product_id":"p1","stock":10,"users":0}`,
			`{"store_id":"s1","product_id":"p1","stock":10,"users":-3}`,
			`{"store_id":"s1","product_id":"p1","users":1}`,
			`{"store_id":"s1","product_id":"p1","stock":10}`,
			`{"store_id":"s1","product_id":"p1","stock":1.5,"users":1}`,
			`{"store_id":"s1","product_id":"p1","stock":10,"users":1,"extra":true}`,
		}
		for _, body := range badBodies {
			resp := postJSON(t, gateway.URL+"/api/eval/setup", body, nil)
			if resp.StatusCode != 400 {
				t.Fatalf("body %s: want 400, got %d", body, resp.StatusCode)
			}
		}
	})

	t.Run("setup refuses a product that cannot be reserved", func(t *testing.T) {
		if _, err := pool.Exec(t.Context(), `INSERT INTO catalog.products
			(id, name, quantity, unit, mrp, selling_price, is_active) VALUES ('retired', 'Retired', 1, 'unit', 1, 1, false)`); err != nil {
			t.Fatal(err)
		}
		const body = `{"store_id":"retired-store","product_id":"retired","stock":10,"users":1}`
		resp, raw := doJSON(t, gateway.URL+"/api/eval/setup", body)
		if resp.StatusCode != 409 || !strings.Contains(string(raw), `"PRODUCT_INACTIVE"`) {
			t.Fatalf("want 409 PRODUCT_INACTIVE, got %d %s", resp.StatusCode, raw)
		}
		validateLive(t, resp, raw)
		var stocks int
		if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM inventory.stocks WHERE product_id = 'retired'`).Scan(&stocks); err != nil || stocks != 0 {
			t.Fatalf("stock rows: %d %v", stocks, err)
		}
	})

	var firstUsers []EvalUser
	t.Run("setup creates opaque fixtures, seeds stock and outbox, issues RS256 tokens", func(t *testing.T) {
		const storeID = "dark-store/blr:01"
		const productID = "sku-milk-500ml"
		firstUsers = EvalSetup(t, gateway.URL, storeID, productID, 100, 2)

		// Verify Catalog store & product defaults and GEO exclusion.
		var storeEval bool
		if err := pool.QueryRow(t.Context(), `SELECT is_evaluation FROM catalog.stores WHERE id = $1`, storeID).Scan(&storeEval); err != nil {
			t.Fatal(err)
		}
		if !storeEval {
			t.Fatal("expected synthetic store to be marked is_evaluation=true")
		}
		// Synthetic store must not be in Redis geo:stores.
		if _, err := rdb.GeoPos(t.Context(), "geo:stores", storeID).Result(); err == nil {
			pos, _ := rdb.GeoPos(t.Context(), "geo:stores", storeID).Result()
			if len(pos) > 0 && pos[0] != nil {
				t.Fatalf("synthetic store leaked into geo:stores: %+v", pos[0])
			}
		}

		var name string
		var mrp, selling, priceVer int64
		var isActive, isFlash, isEval bool
		if err := pool.QueryRow(t.Context(),
			`SELECT name, mrp, selling_price, price_version, is_active, is_flash_sale, is_evaluation FROM catalog.products WHERE id = $1`,
			productID,
		).Scan(&name, &mrp, &selling, &priceVer, &isActive, &isFlash, &isEval); err != nil {
			t.Fatal(err)
		}
		if name != "Evaluation Product" || mrp != 10000 || selling != 10000 || priceVer != 1 || !isActive || isFlash || !isEval {
			t.Fatalf("unexpected product defaults: name=%q mrp=%d selling=%d ver=%d active=%v flash=%v eval=%v",
				name, mrp, selling, priceVer, isActive, isFlash, isEval)
		}

		// Verify Inventory product projection and stock row + StockInitialized outbox.
		var projName string
		var projPrice, projVer int64
		var projActive, projFlash bool
		if err := pool.QueryRow(t.Context(),
			`SELECT name, selling_price, version, is_active, is_flash_sale FROM inventory.product_projection WHERE product_id = $1`,
			productID,
		).Scan(&projName, &projPrice, &projVer, &projActive, &projFlash); err != nil {
			t.Fatal(err)
		}
		if projName != "Evaluation Product" || projPrice != 10000 || projVer != 1 || !projActive || projFlash {
			t.Fatalf("unexpected inventory product_projection: %q price=%d ver=%d active=%v flash=%v",
				projName, projPrice, projVer, projActive, projFlash)
		}

		var total, avail, reserved, sold, ver int64
		if err := pool.QueryRow(t.Context(),
			`SELECT total_stocked, available, reserved, sold, version FROM inventory.stocks WHERE store_id = $1 AND product_id = $2`,
			storeID, productID,
		).Scan(&total, &avail, &reserved, &sold, &ver); err != nil {
			t.Fatal(err)
		}
		if total != 100 || avail != 100 || reserved != 0 || sold != 0 || ver != 1 {
			t.Fatalf("unexpected stock: total=%d avail=%d reserved=%d sold=%d ver=%d", total, avail, reserved, sold, ver)
		}

		var evType, routingKey string
		var payload []byte
		if err := pool.QueryRow(t.Context(),
			`SELECT event_type, routing_key, payload FROM inventory.outbox_events WHERE aggregate_type = 'stock' AND aggregate_id = jsonb_build_object('store_id', $1::text, 'product_id', $2::text) AND aggregate_version = 1`,
			storeID, productID,
		).Scan(&evType, &routingKey, &payload); err != nil {
			t.Fatal(err)
		}
		if evType != "StockInitialized" || routingKey != "stock.initialized" {
			t.Fatalf("unexpected outbox event: %s %s", evType, routingKey)
		}
		var env map[string]any
		if err := json.Unmarshal(payload, &env); err != nil {
			t.Fatal(err)
		}
		data := env["data"].(map[string]any)
		if env["producer"] != "inventory" || env["schema_version"].(float64) != 1 ||
			int64(data["available_qty"].(float64)) != 100 || len(data) != 1 ||
			!strings.HasSuffix(env["occurred_at"].(string), "Z") {
			t.Fatalf("StockInitialized payload violates contract: %s", payload)
		}
	})

	t.Run("setup preserves existing catalog metadata and never regresses projection version", func(t *testing.T) {
		const storeID = "existing-store"
		const productID = "existing-milk"
		if _, err := pool.Exec(t.Context(),
			`INSERT INTO catalog.stores (id, name, latitude, longitude, service_radius_m, is_active, is_evaluation) VALUES ($1, 'Koramangala Dark Store', 12.9352, 77.6245, 3000, TRUE, FALSE)`,
			storeID,
		); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(t.Context(),
			`INSERT INTO catalog.products (id, name, brand, quantity, unit, mrp, selling_price, price_version, is_flash_sale, is_active, is_evaluation) VALUES ($1, 'Amul Taaza Milk', 'Amul', 500, 'ml', 3500, 3000, 3, TRUE, TRUE, FALSE)`,
			productID,
		); err != nil {
			t.Fatal(err)
		}

		EvalSetup(t, gateway.URL, storeID, productID, 0, 1)

		var storeName string
		var storeEval bool
		if err := pool.QueryRow(t.Context(), `SELECT name, is_evaluation FROM catalog.stores WHERE id = $1`, storeID).Scan(&storeName, &storeEval); err != nil {
			t.Fatal(err)
		}
		if storeName != "Koramangala Dark Store" || storeEval {
			t.Fatalf("existing store metadata overwritten: %q eval=%v", storeName, storeEval)
		}

		var projName string
		var projPrice, projVer int64
		var projFlash bool
		if err := pool.QueryRow(t.Context(),
			`SELECT name, selling_price, version, is_flash_sale FROM inventory.product_projection WHERE product_id = $1`,
			productID,
		).Scan(&projName, &projPrice, &projVer, &projFlash); err != nil {
			t.Fatal(err)
		}
		if projName != "Amul Taaza Milk" || projPrice != 3000 || projVer != 3 || !projFlash {
			t.Fatalf("existing product projection mismatch: %q price=%d ver=%d flash=%v", projName, projPrice, projVer, projFlash)
		}

		// Advance projection version to 5 and re-run setup: version must not move backwards.
		if _, err := pool.Exec(t.Context(), `UPDATE inventory.product_projection SET version = 5, selling_price = 3200 WHERE product_id = $1`, productID); err != nil {
			t.Fatal(err)
		}
		EvalSetup(t, gateway.URL, storeID, productID, 15, 1)
		if err := pool.QueryRow(t.Context(), `SELECT selling_price, version FROM inventory.product_projection WHERE product_id = $1`, productID).Scan(&projPrice, &projVer); err != nil {
			t.Fatal(err)
		}
		if projVer != 5 || projPrice != 3200 {
			t.Fatalf("product projection regressed: price=%d ver=%d", projPrice, projVer)
		}
	})

	t.Run("repeating setup resets exact stock, expires live holds and preserves sold units", func(t *testing.T) {
		const storeID = "repeat-store"
		const productID = "repeat-product"
		EvalSetup(t, gateway.URL, storeID, productID, 50, 1)

		// Simulate 10 sold and 7 reserved across two live reservations.
		resActive := uuid.New()
		resPending := uuid.New()
		if _, err := pool.Exec(t.Context(),
			`UPDATE inventory.stocks SET available = 33, reserved = 7, sold = 10, version = 3 WHERE store_id = $1 AND product_id = $2`,
			storeID, productID,
		); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(t.Context(),
			`INSERT INTO inventory.reservations (id, user_id, store_id, product_id, qty, unit_price, price_version, status, expires_at)
			 VALUES ($1, $2, $3, $4, 4, 10000, 1, 'ACTIVE', now() + interval '5 minutes'),
			        ($5, $6, $3, $4, 3, 10000, 1, 'PAYMENT_PENDING', now() + interval '5 minutes')`,
			resActive, uuid.New(), storeID, productID, resPending, uuid.New(),
		); err != nil {
			t.Fatal(err)
		}

		EvalSetup(t, gateway.URL, storeID, productID, 25, 1)

		var total, avail, reserved, sold, ver int64
		if err := pool.QueryRow(t.Context(),
			`SELECT total_stocked, available, reserved, sold, version FROM inventory.stocks WHERE store_id = $1 AND product_id = $2`,
			storeID, productID,
		).Scan(&total, &avail, &reserved, &sold, &ver); err != nil {
			t.Fatal(err)
		}
		if avail != 25 || reserved != 0 || sold != 10 || total != 35 || ver != 6 {
			t.Fatalf("unexpected reset stock: total=%d avail=%d reserved=%d sold=%d ver=%d", total, avail, reserved, sold, ver)
		}

		var liveCount int
		if err := pool.QueryRow(t.Context(),
			`SELECT count(*) FROM inventory.reservations WHERE store_id = $1 AND product_id = $2 AND status != 'EXPIRED'`,
			storeID, productID,
		).Scan(&liveCount); err != nil {
			t.Fatal(err)
		}
		if liveCount != 0 {
			t.Fatalf("expected all live reservations expired, found %d", liveCount)
		}

		var expiredEvents, initEvents int
		if err := pool.QueryRow(t.Context(),
			`SELECT count(*) FILTER (WHERE event_type = 'ReservationExpired'),
			        count(*) FILTER (WHERE event_type = 'StockInitialized')
			 FROM inventory.outbox_events
			 WHERE aggregate_type = 'stock' AND aggregate_id = jsonb_build_object('store_id', $1::text, 'product_id', $2::text)`,
			storeID, productID,
		).Scan(&expiredEvents, &initEvents); err != nil {
			t.Fatal(err)
		}
		if expiredEvents != 2 || initEvents != 2 {
			t.Fatalf("expected 2 ReservationExpired and 2 StockInitialized events, got %d and %d", expiredEvents, initEvents)
		}
	})

	t.Run("JWKS local verification, rotation and outage handling against live gateway", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		verifier := auth.NewJWKSVerifier(ctx, auth.VerifierConfig{
			JWKSURL:            gateway.URL + "/.well-known/jwks.json",
			RefreshInterval:    time.Hour,
			MinRefreshInterval: 50 * time.Millisecond,
			HTTPTimeout:        3 * time.Second,
			ClockSkew:          30 * time.Second,
		})
		app := fiber.New()
		app.Get("/me", auth.RequireCustomer(verifier), func(c fiber.Ctx) error {
			claims, _ := auth.ClaimsFromContext(c.Context())
			return c.JSON(fiber.Map{"sub": claims.Sub, "sid": claims.Sid})
		})

		tokA := firstUsers[0].Token
		req := httptest.NewRequest("GET", "/me", nil)
		req.Header.Set("Authorization", "Bearer "+tokA)
		resp, err := app.Test(req)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != 200 || !strings.Contains(string(body), firstUsers[0].ID) {
			t.Fatalf("expected 200 with user %s, got %d %s", firstUsers[0].ID, resp.StatusCode, body)
		}

		// Tampered token rejected with 401.
		parts := strings.Split(tokA, ".")
		badSig := base64.RawURLEncoding.EncodeToString([]byte("tampered"))
		req = httptest.NewRequest("GET", "/me", nil)
		req.Header.Set("Authorization", "Bearer "+parts[0]+"."+parts[1]+"."+badSig)
		resp, err = app.Test(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != 401 {
			t.Fatalf("tampered token: want 401, got %d", resp.StatusCode)
		}

		// Rotate Gateway to key-b while publishing key-a as extra public key.
		gateway.Restart(t,
			"JWT_SIGNING_KEY_ID=key-b",
			"JWT_SIGNING_KEY_FILE="+keyBPriv,
			"JWT_EXTRA_PUBLIC_KEYS=key-a="+keyAPub,
		)
		rotatedUsers := EvalSetup(t, gateway.URL, "rot-store", "rot-prod", 5, 1)
		tokB := rotatedUsers[0].Token

		// Verifier loads key-b on unknown kid and accepts both key-a and key-b.
		for _, tok := range []string{tokB, tokA} {
			req = httptest.NewRequest("GET", "/me", nil)
			req.Header.Set("Authorization", "Bearer "+tok)
			resp, err = app.Test(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != 200 {
				t.Fatalf("rotation verify: want 200, got %d", resp.StatusCode)
			}
		}

		// Kill Gateway (JWKS outage): known keys from last good set still verify.
		gateway.Kill(t)
		for _, tok := range []string{tokA, tokB} {
			req = httptest.NewRequest("GET", "/me", nil)
			req.Header.Set("Authorization", "Bearer "+tok)
			resp, err = app.Test(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != 200 {
				t.Fatalf("outage verify of known key: want 200, got %d", resp.StatusCode)
			}
		}
		gateway.Restart(t)
	})

	t.Run("internal endpoints enforce per-caller secrets and allowlist", func(t *testing.T) {
		tok := firstUsers[0].Token
		// Customer JWT alone refused on both Catalog and Inventory internal routes.
		for _, target := range []struct {
			url  string
			body string
		}{
			{catalog.URL + "/internal/eval/setup", `{"store_id":"s","product_id":"p"}`},
			{inventory.URL + "/internal/eval/seed", `{"store_id":"s","stock":1,"product":{"id":"p","name":"P","quantity":1,"unit":"u","selling_price":100,"price_version":1,"is_active":true,"is_flash_sale":false}}`},
		} {
			resp := postJSON(t, target.url, target.body, map[string]string{"Authorization": "Bearer " + tok})
			if resp.StatusCode != 401 {
				t.Fatalf("%s with customer JWT alone: want 401, got %d", target.url, resp.StatusCode)
			}
			resp = postJSON(t, target.url, target.body, map[string]string{
				auth.HeaderServiceName:    "gateway",
				auth.HeaderInternalSecret: "wrong-secret",
			})
			if resp.StatusCode != 401 {
				t.Fatalf("%s with wrong secret: want 401, got %d", target.url, resp.StatusCode)
			}
			resp = postJSON(t, target.url, target.body, map[string]string{
				auth.HeaderServiceName:    "checkout",
				auth.HeaderInternalSecret: DefaultCheckoutSecret,
			})
			if resp.StatusCode != 403 {
				t.Fatalf("%s with non-allowlisted caller checkout: want 403, got %d", target.url, resp.StatusCode)
			}
		}
	})

	t.Run("failure in catalog or inventory stops setup without reporting success", func(t *testing.T) {
		var beforeUsers int
		if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM auth.users WHERE is_evaluation = TRUE`).Scan(&beforeUsers); err != nil {
			t.Fatal(err)
		}

		catalog.Kill(t)
		resp := postJSON(t, gateway.URL+"/api/eval/setup", `{"store_id":"fail-cat-s","product_id":"fail-cat-p","stock":10,"users":2}`, nil)
		if resp.StatusCode == 200 {
			t.Fatal("expected failure when catalog is down")
		}
		catalog.Restart(t)

		var stockCount int
		if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM inventory.stocks WHERE store_id = 'fail-cat-s'`).Scan(&stockCount); err != nil {
			t.Fatal(err)
		}
		if stockCount != 0 {
			t.Fatalf("inventory should not be seeded when catalog failed, got %d rows", stockCount)
		}

		inventory.Kill(t)
		resp = postJSON(t, gateway.URL+"/api/eval/setup", `{"store_id":"fail-inv-s","product_id":"fail-inv-p","stock":10,"users":2}`, nil)
		if resp.StatusCode == 200 {
			t.Fatal("expected failure when inventory is down")
		}
		inventory.Restart(t)

		var afterUsers int
		if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM auth.users WHERE is_evaluation = TRUE`).Scan(&afterUsers); err != nil {
			t.Fatal(err)
		}
		if afterUsers != beforeUsers {
			t.Fatalf("failed setups must not persist auth users: before=%d after=%d", beforeUsers, afterUsers)
		}
	})

	t.Run("cleanup removes expired eval sessions and orphan eval users without touching real accounts", func(t *testing.T) {
		realUserID := uuid.New()
		realSessionID := uuid.New()
		if _, err := pool.Exec(t.Context(),
			`INSERT INTO auth.users (id, phone, name, status, is_evaluation) VALUES ($1, '+919876543210', 'Real Customer', 'ACTIVE', FALSE)`,
			realUserID,
		); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(t.Context(),
			`INSERT INTO auth.sessions (id, user_id, refresh_token_hash, expires_at) VALUES ($1, $2, $3, now() - interval '1 hour')`,
			realSessionID, realUserID, []byte("real-session-hash-digest"),
		); err != nil {
			t.Fatal(err)
		}

		shortGW := s.Start(t, "gateway", append(InternalAuthEnv(),
			"CATALOG_URL="+catalog.URL,
			"INVENTORY_URL="+inventory.URL,
			"EVAL_ENABLED=true",
			"JWT_ACCESS_TTL=300ms",
			"EVAL_CLEANUP_INTERVAL=100ms",
		)...)
		evalUsers := EvalSetup(t, shortGW.URL, "cleanup-s", "cleanup-p", 5, 2)
		evalIDs := []string{evalUsers[0].ID, evalUsers[1].ID}

		Eventually(t, 10*time.Second, func() bool {
			var remaining int
			if err := pool.QueryRow(t.Context(),
				`SELECT count(*) FROM auth.users WHERE id = ANY($1::uuid[])`,
				evalIDs,
			).Scan(&remaining); err != nil {
				return false
			}
			return remaining == 0
		})

		var remainingEvalSessions int
		if err := pool.QueryRow(t.Context(),
			`SELECT count(*) FROM auth.sessions WHERE user_id = ANY($1::uuid[])`,
			evalIDs,
		).Scan(&remainingEvalSessions); err != nil {
			t.Fatal(err)
		}
		if remainingEvalSessions != 0 {
			t.Fatalf("expected 0 remaining eval sessions, got %d", remainingEvalSessions)
		}

		var realUserExists, realSessionExists bool
		if err := pool.QueryRow(t.Context(), `SELECT EXISTS (SELECT 1 FROM auth.users WHERE id = $1)`, realUserID).Scan(&realUserExists); err != nil {
			t.Fatal(err)
		}
		if err := pool.QueryRow(t.Context(), `SELECT EXISTS (SELECT 1 FROM auth.sessions WHERE id = $1)`, realSessionID).Scan(&realSessionExists); err != nil {
			t.Fatal(err)
		}
		if !realUserExists || !realSessionExists {
			t.Fatalf("cleanup touched real account: user=%v session=%v", realUserExists, realSessionExists)
		}
	})
}

func postJSON(t *testing.T, url, body string, headers map[string]string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, bytes.NewBufferString(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp
}
