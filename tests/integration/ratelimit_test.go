package integration

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"testing"
	"time"
)

func TestRateLimitsAcrossReplicasDevicesAndRoutes(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	catalog := s.Start(t, "catalog", InternalAuthEnv()...)
	inventory := s.Start(t, "inventory", InternalAuthEnv()...)
	checkout := s.Start(t, "checkout", append(InternalAuthEnv(), "INVENTORY_URL="+inventory.URL)...)

	key, _, _ := WriteTestKeyPEM(t, s.dir, "rl-key")
	gwEnv := append(InternalAuthEnv(),
		"CATALOG_URL="+catalog.URL,
		"INVENTORY_URL="+inventory.URL,
		"CHECKOUT_URL="+checkout.URL,
		"JWT_SIGNING_KEY_ID=rl-key",
		"JWT_SIGNING_KEY_FILE="+key,
		"MOCK_OTP_ENABLED=true",
		"OTP_RESEND_COOLDOWN=1ms",
		"EVAL_ENABLED=true",
		// The default bursts, with refills too slow to return a token while a
		// slow machine is still spending one.
		"RATE_LIMIT_CART_CHECKOUT_RATE=0.1",
		"RATE_LIMIT_ORDERS_RATE=0.1",
	)
	gw1 := s.Start(t, "gateway", gwEnv...)
	gw2 := s.Start(t, "gateway", gwEnv...)
	jwks := "JWKS_URL=" + gw1.URL + "/.well-known/jwks.json"
	inventory.Restart(t, jwks)
	checkout.Restart(t, jwks, "GATEWAY_URL="+gw1.URL)

	// Sign in Customer A on two separate devices (same sub, different sids) and Customer B on one device.
	phoneA := "+919800000101"
	phoneB := "+919800000102"
	tokenA1 := signInMockOTP(t, gw1.URL, phoneA)
	tokenA2 := signInMockOTP(t, gw2.URL, phoneA)
	tokenB := signInMockOTP(t, gw1.URL, phoneB)

	client := &http.Client{Timeout: 5 * time.Second}

	// Default cart + checkout burst of 20, shared across replicas, devices and routes.
	// Send 20 requests fast across gw1/gw2, device1/device2, and cart/checkout endpoints.
	for i := range 20 {
		gw := gw1.URL
		if i%2 == 1 {
			gw = gw2.URL
		}
		tok := tokenA1
		if i%3 == 1 {
			tok = tokenA2
		}
		var req *http.Request
		var err error
		resID := "00000000-0000-0000-0000-000000000099"
		switch i % 6 {
		case 0:
			req, err = http.NewRequestWithContext(t.Context(), http.MethodGet, gw+"/api/cart", nil)
		case 1:
			req, err = http.NewRequestWithContext(t.Context(), http.MethodPost, gw+"/api/cart/reserve", bytes.NewBufferString(`{}`))
			req.Header.Set("Content-Type", "application/json")
		case 2:
			req, err = http.NewRequestWithContext(t.Context(), http.MethodPatch, gw+"/api/cart/reservations/"+resID, bytes.NewBufferString(`{}`))
			req.Header.Set("Content-Type", "application/json")
		case 3:
			req, err = http.NewRequestWithContext(t.Context(), http.MethodDelete, gw+"/api/cart/reservations/"+resID, nil)
		case 4:
			req, err = http.NewRequestWithContext(t.Context(), http.MethodPost, gw+"/api/cart/revalidate", bytes.NewBufferString(`{}`))
			req.Header.Set("Content-Type", "application/json")
		default:
			req, err = http.NewRequestWithContext(t.Context(), http.MethodPost, gw+"/api/checkout", bytes.NewBufferString(`{}`))
			req.Header.Set("Content-Type", "application/json")
		}
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode == http.StatusTooManyRequests {
			t.Fatalf("request %d unexpectedly rate-limited (burst 20)", i)
		}
		assertBucketHeaders(t, resp.Header, 20)
	}

	// Exhaust any fractional refill within a few immediate calls and verify 429 on replica 2 / device 2.
	var limitedResp *http.Response
	for range 5 {
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, gw2.URL+"/api/cart", nil)
		req.Header.Set("Authorization", "Bearer "+tokenA2)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode == http.StatusTooManyRequests {
			limitedResp = resp
			break
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}
	if limitedResp == nil {
		t.Fatal("expected Customer A to hit 429 on cart/checkout bucket across replicas/devices")
	}
	assertRateLimited(t, limitedResp, 20)

	// Customer A's order polling has an independent budget, default burst 5.
	orderID := "00000000-0000-0000-0000-000000000001"
	for i := range 5 {
		gw := gw1.URL
		if i%2 == 1 {
			gw = gw2.URL
		}
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, gw+"/api/orders/"+orderID, nil)
		req.Header.Set("Authorization", "Bearer "+tokenA1)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode == http.StatusTooManyRequests {
			t.Fatalf("order poll %d unexpectedly rate-limited (burst 5)", i)
		}
		assertBucketHeaders(t, resp.Header, 5)
	}
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, gw2.URL+"/api/orders/"+orderID, nil)
	req.Header.Set("Authorization", "Bearer "+tokenA2)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	assertRateLimited(t, resp, 5)

	// Customer B behind the same IP (127.0.0.1) is completely unaffected on both buckets.
	req, _ = http.NewRequestWithContext(t.Context(), http.MethodGet, gw1.URL+"/api/cart", nil)
	req.Header.Set("Authorization", "Bearer "+tokenB)
	resp, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode == http.StatusTooManyRequests {
		t.Fatalf("Customer B was affected by Customer A on same IP")
	}
	assertBucketHeaders(t, resp.Header, 20)
	if resp.Header.Get("X-RateLimit-Remaining") != "19" {
		t.Fatalf("Customer B remaining = %q, want 19", resp.Header.Get("X-RateLimit-Remaining"))
	}

	// Public catalog reads default to 2000/s burst 4000 per IP.
	resp, err = client.Get(gw1.URL + "/api/stores/store-1/products")
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("catalog read status = %d, want 200", resp.StatusCode)
	}
	assertBucketHeaders(t, resp.Header, 4000)
}

func TestRateLimitAuthAndRevocationBeforeBudget(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	inventory := s.Start(t, "inventory", InternalAuthEnv()...)
	gw := s.Start(t, "gateway", append(InternalAuthEnv(),
		"INVENTORY_URL="+inventory.URL,
		"MOCK_OTP_ENABLED=true",
		"OTP_RESEND_COOLDOWN=1ms",
		"RATE_LIMIT_CART_CHECKOUT_RATE=0.1",
		"RATE_LIMIT_CART_CHECKOUT_BURST=1",
	)...)
	inventory.Restart(t, "JWKS_URL="+gw.URL+"/.well-known/jwks.json")

	phone := "+919800000201"
	tok1 := signInMockOTP(t, gw.URL, phone)
	tok2 := signInMockOTP(t, gw.URL, phone)

	client := &http.Client{Timeout: 5 * time.Second}

	// Revoke device 1 session.
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, gw.URL+"/api/auth/logout", nil)
	req.Header.Set("Authorization", "Bearer "+tok1)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("logout status = %d, want 204", resp.StatusCode)
	}

	// Missing token, tampered token, and revoked token must all fail with 401 BEFORE consuming budget.
	for _, authHeader := range []string{"", "Bearer " + tok2 + "tampered", "Bearer " + tok1, "Bearer " + tok1} {
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, gw.URL+"/api/cart", nil)
		if authHeader != "" {
			req.Header.Set("Authorization", authHeader)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("authHeader=%q status = %d, want 401", authHeader, resp.StatusCode)
		}
	}

	// Active token still has its full burst of 1 available.
	req, _ = http.NewRequestWithContext(t.Context(), http.MethodGet, gw.URL+"/api/cart", nil)
	req.Header.Set("Authorization", "Bearer "+tok2)
	resp, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("valid token status = %d, want 200 (budget must not have been spent)", resp.StatusCode)
	}
	assertBucketHeaders(t, resp.Header, 1)
}

func TestRateLimitClientIPTrustedProxyAndUnbucketedRoutes(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	catalog := s.Start(t, "catalog", InternalAuthEnv()...)
	inventory := s.Start(t, "inventory", InternalAuthEnv()...)
	checkout := s.Start(t, "checkout", append(InternalAuthEnv(), "INVENTORY_URL="+inventory.URL)...)

	// Gateway 1: NO trusted proxies, tight catalog burst 2.
	gwUntrusted := s.Start(t, "gateway", append(InternalAuthEnv(),
		"CATALOG_URL="+catalog.URL,
		"INVENTORY_URL="+inventory.URL,
		"CHECKOUT_URL="+checkout.URL,
		"EVAL_ENABLED=true",
		"RATE_LIMIT_CATALOG_RATE=0.2",
		"RATE_LIMIT_CATALOG_BURST=2",
		"RATE_LIMIT_CART_CHECKOUT_RATE=0.2",
		"RATE_LIMIT_CART_CHECKOUT_BURST=1",
	)...)
	// Gateway 2: trusts 127.0.0.1/32, tight catalog burst 2.
	gwTrusted := s.Start(t, "gateway", append(InternalAuthEnv(),
		"CATALOG_URL="+catalog.URL,
		"TRUSTED_PROXIES=127.0.0.1/32",
		"RATE_LIMIT_CATALOG_RATE=0.2",
		"RATE_LIMIT_CATALOG_BURST=2",
	)...)

	client := &http.Client{Timeout: 5 * time.Second}

	// Forged X-Forwarded-For headers have no effect when peer is untrusted.
	for i, fakeIP := range []string{"198.51.100.1", "198.51.100.2"} {
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, gwUntrusted.URL+"/api/stores/s1/products", nil)
		req.Header.Set("X-Forwarded-For", fakeIP)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("req %d status = %d, want 200", i, resp.StatusCode)
		}
	}
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, gwUntrusted.URL+"/api/stores/s1/products", nil)
	req.Header.Set("X-Forwarded-For", "198.51.100.3")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	assertRateLimited(t, resp, 2)

	// The public catalog routes share a bucket per trusted client IP, and a
	// spoofed leftmost IP cannot bypass the rightmost untrusted IP's bucket.
	for _, path := range []string{"/api/locations", "/api/products?lat=0&lng=0"} {
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, gwTrusted.URL+path, nil)
		req.Header.Set("X-Forwarded-For", "203.0.113.10")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("trusted proxy client A status = %d, want 200", resp.StatusCode)
		}
	}
	req, _ = http.NewRequestWithContext(t.Context(), http.MethodGet, gwTrusted.URL+"/api/stores/s1/products", nil)
	req.Header.Set("X-Forwarded-For", "1.2.3.4, 203.0.113.10")
	resp, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	assertRateLimited(t, resp, 2)

	// Different forwarded client IP is unaffected.
	req, _ = http.NewRequestWithContext(t.Context(), http.MethodGet, gwTrusted.URL+"/api/stores/s1/products", nil)
	req.Header.Set("X-Forwarded-For", "203.0.113.11")
	resp, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("trusted proxy client B status = %d, want 200", resp.StatusCode)
	}

	// Payment webhook and evaluation setup have no Customer or IP bucket.
	for i := range 4 {
		EvalSetup(t, gwUntrusted.URL, "store-eval", "prod-eval", 10, 1)
		body := `{"event_id":"evt-rl-` + strconv.Itoa(i) + `","order_id":"00000000-0000-0000-0000-000000000001","status":"SUCCESS"}`
		wreq, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, gwUntrusted.URL+"/api/payments/webhook", bytes.NewBufferString(body))
		wreq.Header.Set("Content-Type", "application/json")
		wreq.Header.Set("X-Signature", signature(body, webhookSecret, time.Now()))
		wresp, err := client.Do(wreq)
		if err != nil {
			t.Fatal(err)
		}
		io.Copy(io.Discard, wresp.Body)
		wresp.Body.Close()
		if wresp.StatusCode == http.StatusTooManyRequests {
			t.Fatalf("webhook %d unexpectedly rate-limited", i)
		}
		if wresp.Header.Get("X-RateLimit-Limit") != "" {
			t.Fatalf("webhook should have no rate-limit headers, got %q", wresp.Header.Get("X-RateLimit-Limit"))
		}
	}
}

func TestRateLimitRefillIdleTTLAndRedisRecovery(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	catalog := s.Start(t, "catalog", InternalAuthEnv()...)
	inventory := s.Start(t, "inventory", InternalAuthEnv()...)

	// gwDefault verifies default fallback (200/s burst 400) when Redis is down.
	gwDefault := s.Start(t, "gateway", append(InternalAuthEnv(),
		"CATALOG_URL="+catalog.URL,
		"INVENTORY_URL="+inventory.URL,
		"MOCK_OTP_ENABLED=true",
		"OTP_RESEND_COOLDOWN=1ms",
		"RATE_LIMIT_ORDERS_RATE=2",
		"RATE_LIMIT_ORDERS_BURST=5",
	)...)
	// gwFast configures a small distributed bucket (0.5/s burst 2) and fallback
	// (0.2/s burst 2). A token takes 2s to return, longer than three requests.
	gwFast := s.Start(t, "gateway", append(InternalAuthEnv(),
		"CATALOG_URL="+catalog.URL,
		"RATE_LIMIT_CATALOG_RATE=0.5",
		"RATE_LIMIT_CATALOG_BURST=2",
		"RATE_LIMIT_CATALOG_FALLBACK_RATE=0.2",
		"RATE_LIMIT_CATALOG_FALLBACK_BURST=2",
	)...)
	inventory.Restart(t, "JWKS_URL="+gwDefault.URL+"/.well-known/jwks.json")

	client := &http.Client{Timeout: 5 * time.Second}

	// Exhaust the burst of 2, hit 429, then wait for the refill.
	for range 2 {
		resp, err := client.Get(gwFast.URL + "/api/stores/s1/products")
		if err != nil {
			t.Fatal(err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("initial burst status = %d, want 200", resp.StatusCode)
		}
	}
	resp, err := client.Get(gwFast.URL + "/api/stores/s1/products")
	if err != nil {
		t.Fatal(err)
	}
	assertRateLimited(t, resp, 2)

	Eventually(t, 10*time.Second, func() bool {
		r, err := client.Get(gwFast.URL + "/api/stores/s1/products")
		if err != nil {
			return false
		}
		io.Copy(io.Discard, r.Body)
		r.Body.Close()
		return r.StatusCode == http.StatusOK
	})

	// Idle state expires only after a full refill: for orders (2/s burst 5 -> 2500ms full refill),
	// verify the Redis key TTL is at least 1500ms immediately after a request.
	tok := signInMockOTP(t, gwDefault.URL, "+919800000301")
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, gwDefault.URL+"/api/orders/00000000-0000-0000-0000-000000000001", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	rdb := testRedis(t, s)
	keys, err := rdb.Keys(t.Context(), "ratelimit:orders:*").Result()
	if err != nil || len(keys) != 1 {
		t.Fatalf("orders bucket keys = %v, err = %v", keys, err)
	}
	pttl, err := rdb.PTTL(t.Context(), keys[0]).Result()
	if err != nil {
		t.Fatal(err)
	}
	if pttl < 1500*time.Millisecond || pttl > 3000*time.Millisecond {
		t.Fatalf("idle PTTL = %s, want ~2500ms (full refill time)", pttl)
	}

	// Kill Redis: catalog falls back to bounded in-memory limits (400 default on gwDefault, 2 on gwFast);
	// protected routes fail closed with 503.
	s.KillDependency(t, "redis")

	resp, err = client.Get(gwDefault.URL + "/api/stores/s1/products")
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("gwDefault catalog during Redis outage = %d, want 200", resp.StatusCode)
	}
	assertBucketHeaders(t, resp.Header, 400)

	// Protected route fails closed with 503 while Redis is down.
	req, _ = http.NewRequestWithContext(t.Context(), http.MethodGet, gwDefault.URL+"/api/cart", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("protected route during Redis outage = %d, want 503", resp.StatusCode)
	}

	// gwFast enforces its bounded in-memory fallback (burst 2).
	for range 2 {
		resp, err := client.Get(gwFast.URL + "/api/stores/s1/products")
		if err != nil {
			t.Fatal(err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("gwFast fallback status = %d, want 200", resp.StatusCode)
		}
	}
	resp, err = client.Get(gwFast.URL + "/api/stores/s1/products")
	if err != nil {
		t.Fatal(err)
	}
	assertRateLimited(t, resp, 2)

	// Restart Redis: catalog immediately returns to shared Redis limits (4000 on gwDefault, 2 on gwFast).
	s.RestartDependency(t, "redis")
	Eventually(t, 20*time.Second, func() bool {
		r, err := client.Get(gwDefault.URL + "/api/stores/s1/products")
		if err != nil {
			return false
		}
		io.Copy(io.Discard, r.Body)
		r.Body.Close()
		return r.StatusCode == http.StatusOK && r.Header.Get("X-RateLimit-Limit") == "4000"
	})
}

func signInMockOTP(t *testing.T, gatewayURL, phone string) string {
	t.Helper()
	client := &http.Client{Timeout: 5 * time.Second}
	reqBody, _ := json.Marshal(map[string]string{"phone": phone})
	resp, err := client.Post(gatewayURL+"/api/auth/otp/request", "application/json", bytes.NewReader(reqBody))
	if err != nil {
		t.Fatal(err)
	}
	var challenge struct {
		ChallengeID string `json:"challenge_id"`
	}
	json.NewDecoder(resp.Body).Decode(&challenge)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || challenge.ChallengeID == "" {
		t.Fatalf("otp request for %s: status=%d", phone, resp.StatusCode)
	}

	verifyBody, _ := json.Marshal(map[string]string{"challenge_id": challenge.ChallengeID, "otp": "123456"})
	resp, err = client.Post(gatewayURL+"/api/auth/otp/verify", "application/json", bytes.NewReader(verifyBody))
	if err != nil {
		t.Fatal(err)
	}
	var out struct {
		AccessToken string `json:"access_token"`
	}
	json.NewDecoder(resp.Body).Decode(&out)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || out.AccessToken == "" {
		t.Fatalf("otp verify for %s: status=%d", phone, resp.StatusCode)
	}
	return out.AccessToken
}

func assertBucketHeaders(t *testing.T, h http.Header, wantLimit int) {
	t.Helper()
	if got := h.Get("X-RateLimit-Limit"); got != strconv.Itoa(wantLimit) {
		t.Fatalf("X-RateLimit-Limit = %q, want %d", got, wantLimit)
	}
	if rem, err := strconv.Atoi(h.Get("X-RateLimit-Remaining")); err != nil || rem < 0 || rem > wantLimit {
		t.Fatalf("X-RateLimit-Remaining = %q, want integer in [0, %d]", h.Get("X-RateLimit-Remaining"), wantLimit)
	}
	if reset, err := strconv.ParseInt(h.Get("X-RateLimit-Reset"), 10, 64); err != nil || reset <= 0 {
		t.Fatalf("X-RateLimit-Reset = %q, want positive unix timestamp", h.Get("X-RateLimit-Reset"))
	}
}

func assertRateLimited(t *testing.T, resp *http.Response, wantLimit int) {
	t.Helper()
	defer resp.Body.Close()
	var body struct {
		Code string `json:"code"`
	}
	json.NewDecoder(resp.Body).Decode(&body)
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429 (code=%q)", resp.StatusCode, body.Code)
	}
	if body.Code != "RATE_LIMIT_EXCEEDED" {
		t.Fatalf("429 code = %q, want RATE_LIMIT_EXCEEDED", body.Code)
	}
	assertBucketHeaders(t, resp.Header, wantLimit)
	if resp.Header.Get("X-RateLimit-Remaining") != "0" {
		t.Fatalf("429 X-RateLimit-Remaining = %q, want 0", resp.Header.Get("X-RateLimit-Remaining"))
	}
	if ra, err := strconv.Atoi(resp.Header.Get("Retry-After")); err != nil || ra < 1 {
		t.Fatalf("429 Retry-After = %q, want whole seconds >= 1", resp.Header.Get("Retry-After"))
	}
}
