package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"blinkut/internal/auth"

	"github.com/gofiber/fiber/v3"
)

func TestLoadRateLimitConfigDefaultsAndOverrides(t *testing.T) {
	cfg, err := loadRateLimitConfig()
	if err != nil {
		t.Fatalf("defaults: %v", err)
	}
	if cfg.CartCheckout != (tokenBudget{rate: 10, burst: 20}) {
		t.Fatalf("CartCheckout = %+v, want 10/20", cfg.CartCheckout)
	}
	if cfg.Orders != (tokenBudget{rate: 2, burst: 5}) {
		t.Fatalf("Orders = %+v, want 2/5", cfg.Orders)
	}
	if cfg.Catalog != (tokenBudget{rate: 2000, burst: 4000}) {
		t.Fatalf("Catalog = %+v, want 2000/4000", cfg.Catalog)
	}
	if cfg.CatalogFallback != (tokenBudget{rate: 200, burst: 400}) {
		t.Fatalf("CatalogFallback = %+v, want 200/400", cfg.CatalogFallback)
	}
	if cfg.FallbackMaxEntries != 10000 {
		t.Fatalf("FallbackMaxEntries = %d, want 10000", cfg.FallbackMaxEntries)
	}

	t.Setenv("RATE_LIMIT_CART_CHECKOUT_RATE", "0")
	if _, err := loadRateLimitConfig(); err == nil {
		t.Fatal("expected error for zero rate")
	}
	t.Setenv("RATE_LIMIT_CART_CHECKOUT_RATE", "25.5")
	t.Setenv("RATE_LIMIT_CART_CHECKOUT_BURST", "50")
	t.Setenv("TRUSTED_PROXIES", "127.0.0.1/32,10.0.0.0/8")
	cfg, err = loadRateLimitConfig()
	if err != nil {
		t.Fatalf("overrides: %v", err)
	}
	if cfg.CartCheckout != (tokenBudget{rate: 25.5, burst: 50}) {
		t.Fatalf("CartCheckout override = %+v", cfg.CartCheckout)
	}
	if len(cfg.TrustedProxies.prefixes) != 2 {
		t.Fatalf("TrustedProxies = %d, want 2", len(cfg.TrustedProxies.prefixes))
	}
}

func TestMemoryBucketsRefillAndBoundedEviction(t *testing.T) {
	now := time.Unix(1700000000, 0)
	mb := newMemoryBuckets(2, func() time.Time { return now })
	budget := tokenBudget{rate: 10, burst: 2}

	// Consume full burst for ip-1.
	d1 := mb.allow("ip-1", budget)
	d2 := mb.allow("ip-1", budget)
	d3 := mb.allow("ip-1", budget)
	if !d1.allowed || d1.remaining != 1 || d1.limit != 2 {
		t.Fatalf("d1 = %+v", d1)
	}
	if !d2.allowed || d2.remaining != 0 {
		t.Fatalf("d2 = %+v", d2)
	}
	if d3.allowed || d3.remaining != 0 || d3.retryAfterMS <= 0 {
		t.Fatalf("d3 = %+v", d3)
	}

	// Advance 100ms (1 token refilled at 10/s).
	now = now.Add(100 * time.Millisecond)
	d4 := mb.allow("ip-1", budget)
	if !d4.allowed || d4.remaining != 0 {
		t.Fatalf("d4 after 100ms refill = %+v", d4)
	}

	// Fill capacity with ip-2, then add ip-3: map stays bounded at maxEntries=2.
	mb.allow("ip-2", budget)
	now = now.Add(10 * time.Millisecond)
	mb.allow("ip-3", budget)
	if got := mb.len(); got != 2 {
		t.Fatalf("len = %d, want bounded at 2", got)
	}

	// Advance past full refill (200ms) and add ip-4: inactive entries are evicted.
	now = now.Add(250 * time.Millisecond)
	mb.allow("ip-4", budget)
	if got := mb.len(); got != 1 {
		t.Fatalf("len after idle eviction = %d, want 1", got)
	}
}

type stubBucketStore func(ctx context.Context, key string, b tokenBudget) (limitDecision, error)

func (f stubBucketStore) allow(ctx context.Context, key string, b tokenBudget) (limitDecision, error) {
	return f(ctx, key, b)
}

func TestRateLimiterMiddlewareHeadersAndFallback(t *testing.T) {
	cfg, err := loadRateLimitConfig()
	if err != nil {
		t.Fatal(err)
	}
	cfg.CatalogFallback = tokenBudget{rate: 10, burst: 2}

	redisDown := false
	rl, err := newRateLimiterWithStore(cfg, stubBucketStore(func(_ context.Context, _ string, b tokenBudget) (limitDecision, error) {
		if redisDown {
			return limitDecision{}, errors.New("redis down")
		}
		return limitDecision{allowed: true, limit: b.burst, remaining: b.burst - 1, resetAt: time.Now().Unix() + 1}, nil
	}))
	if err != nil {
		t.Fatal(err)
	}

	app := fiber.New()
	app.Get("/catalog", rl.middleware("catalog"), func(c fiber.Ctx) error {
		// Simulate fasthttp proxy resetting response headers before returning.
		c.Response().Reset()
		return c.SendStatus(fiber.StatusOK)
	})
	app.Get("/orders", func(c fiber.Ctx) error {
		c.SetContext(auth.WithClaims(c.Context(), auth.Claims{Sub: "user-1", Sid: "sid-1"}))
		return c.Next()
	}, rl.middleware("orders"), func(c fiber.Ctx) error {
		return c.SendStatus(fiber.StatusOK)
	})

	// Redis up: headers survive upstream response reset.
	resp, err := app.Test(httptest.NewRequest("GET", "/catalog", nil))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 || resp.Header.Get("X-RateLimit-Limit") != "4000" ||
		resp.Header.Get("X-RateLimit-Remaining") != "3999" || resp.Header.Get("X-RateLimit-Reset") == "" {
		t.Fatalf("unexpected headers: status=%d headers=%v", resp.StatusCode, resp.Header)
	}

	// Redis down: catalog uses bounded fallback (burst 2), 3rd returns 429 with Retry-After.
	redisDown = true
	for i := range 2 {
		resp, err := app.Test(httptest.NewRequest("GET", "/catalog", nil))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != 200 || resp.Header.Get("X-RateLimit-Limit") != "2" {
			t.Fatalf("fallback req %d: status=%d limit=%q", i, resp.StatusCode, resp.Header.Get("X-RateLimit-Limit"))
		}
	}
	resp, err = app.Test(httptest.NewRequest("GET", "/catalog", nil))
	if err != nil {
		t.Fatal(err)
	}
	var body struct{ Code string }
	json.NewDecoder(resp.Body).Decode(&body)
	resp.Body.Close()
	if resp.StatusCode != 429 || body.Code != "RATE_LIMIT_EXCEEDED" {
		t.Fatalf("fallback 3rd req: status=%d code=%q", resp.StatusCode, body.Code)
	}
	if ra, err := strconv.Atoi(resp.Header.Get("Retry-After")); err != nil || ra < 1 {
		t.Fatalf("Retry-After = %q, want integer >= 1", resp.Header.Get("Retry-After"))
	}

	// Redis down on customer route without fallback fails closed with 503.
	resp, err = app.Test(httptest.NewRequest("GET", "/orders", nil))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 503 {
		t.Fatalf("customer route with Redis down: status=%d, want 503", resp.StatusCode)
	}

	// Redis recovered: catalog immediately returns to distributed limit (4000).
	redisDown = false
	resp, err = app.Test(httptest.NewRequest("GET", "/catalog", nil))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 || resp.Header.Get("X-RateLimit-Limit") != "4000" {
		t.Fatalf("recovered catalog: status=%d limit=%q", resp.StatusCode, resp.Header.Get("X-RateLimit-Limit"))
	}
}

// Guests must not wait for the store's timeout on every listing of an outage.
func TestCatalogReadsStopAskingAFailedStore(t *testing.T) {
	cfg, err := loadRateLimitConfig()
	if err != nil {
		t.Fatal(err)
	}
	asked := 0
	rl, err := newRateLimiterWithStore(cfg, stubBucketStore(func(context.Context, string, tokenBudget) (limitDecision, error) {
		asked++
		return limitDecision{}, errors.New("redis down")
	}))
	if err != nil {
		t.Fatal(err)
	}
	app := fiber.New()
	app.Get("/catalog", rl.middleware("catalog"), func(c fiber.Ctx) error { return c.SendStatus(fiber.StatusOK) })
	for i := range 50 {
		resp, err := app.Test(httptest.NewRequest("GET", "/catalog", nil))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != 200 || resp.Header.Get("X-RateLimit-Limit") != "400" {
			t.Fatalf("request %d: status=%d limit=%q", i, resp.StatusCode, resp.Header.Get("X-RateLimit-Limit"))
		}
	}
	if asked != 10 { // Flow 07 §7.7.2: consecutive failures that open a circuit.
		t.Fatalf("a failed store was asked %d times in 50 requests, want 10", asked)
	}
}

// A read that can do without the store must not wait long for one that hangs.
func TestCatalogReadsGiveUpOnAHangingStore(t *testing.T) {
	cfg, err := loadRateLimitConfig()
	if err != nil {
		t.Fatal(err)
	}
	var budgets []time.Duration
	rl, err := newRateLimiterWithStore(cfg, stubBucketStore(func(ctx context.Context, _ string, _ tokenBudget) (limitDecision, error) {
		if at, ok := ctx.Deadline(); ok {
			budgets = append(budgets, time.Until(at))
		}
		return limitDecision{}, context.DeadlineExceeded
	}))
	if err != nil {
		t.Fatal(err)
	}
	app := fiber.New()
	app.Get("/catalog", rl.middleware("catalog"), func(c fiber.Ctx) error { return c.SendStatus(fiber.StatusOK) })
	resp, err := app.Test(httptest.NewRequest("GET", "/catalog", nil))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 || len(budgets) != 1 || budgets[0] > 200*time.Millisecond {
		t.Fatalf("status %d after waiting up to %v, want 200 within 200ms", resp.StatusCode, budgets)
	}
}
