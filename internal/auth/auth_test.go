package auth_test

import (
	"context"
	"crypto"
	"crypto/hmac"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"blinkut/internal/auth"

	"github.com/gofiber/fiber/v3"
	"github.com/google/uuid"
)

func mustKey(t *testing.T) *rsa.PrivateKey {
	t.Helper()
	k, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func makeRawJWT(t *testing.T, header, claims map[string]any, sign func(signingInput string) []byte) string {
	t.Helper()
	hb, err := json.Marshal(header)
	if err != nil {
		t.Fatal(err)
	}
	cb, err := json.Marshal(claims)
	if err != nil {
		t.Fatal(err)
	}
	input := base64.RawURLEncoding.EncodeToString(hb) + "." + base64.RawURLEncoding.EncodeToString(cb)
	sig := sign(input)
	return input + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func signRS256(t *testing.T, key *rsa.PrivateKey) func(string) []byte {
	t.Helper()
	return func(input string) []byte {
		h := sha256.Sum256([]byte(input))
		sig, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, h[:])
		if err != nil {
			t.Fatal(err)
		}
		return sig
	}
}

func TestSignerHeaderClaimsAndJWKS(t *testing.T) {
	keyA := mustKey(t)
	keyB := mustKey(t)
	signer, err := auth.NewSigner("key-a", keyA, map[string]*rsa.PublicKey{"key-b": &keyB.PublicKey})
	if err != nil {
		t.Fatal(err)
	}
	userID := uuid.New()
	sessionID := uuid.New()
	now := time.Now().UTC().Truncate(time.Second)
	exp := now.Add(15 * time.Minute)

	tok, jti, err := signer.Sign(userID, sessionID, now, exp)
	if err != nil {
		t.Fatal(err)
	}
	parts := strings.Split(tok, ".")
	if len(parts) != 3 {
		t.Fatalf("expected 3 JWT segments, got %d", len(parts))
	}

	var hdr map[string]any
	hb, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(hb, &hdr); err != nil {
		t.Fatal(err)
	}
	if hdr["alg"] != "RS256" || hdr["typ"] != "JWT" || hdr["kid"] != "key-a" || len(hdr) != 3 {
		t.Fatalf("unexpected header: %#v", hdr)
	}

	var payload map[string]any
	pb, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(pb, &payload); err != nil {
		t.Fatal(err)
	}
	if payload["sub"] != userID.String() || payload["sid"] != sessionID.String() || payload["jti"] != jti.String() ||
		payload["iss"] != "blinkut" || payload["aud"] != "blinkut-api" || payload["role"] != "customer" ||
		int64(payload["iat"].(float64)) != now.Unix() || int64(payload["exp"].(float64)) != exp.Unix() ||
		len(payload) != 8 {
		t.Fatalf("unexpected claims: %#v", payload)
	}

	// JWKS contains only public key fields for key-a and key-b.
	jwksJSON, err := json.Marshal(signer.JWKS())
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Keys []map[string]any `json:"keys"`
	}
	if err := json.Unmarshal(jwksJSON, &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc.Keys) != 2 {
		t.Fatalf("expected 2 JWKS keys, got %d", len(doc.Keys))
	}
	for _, k := range doc.Keys {
		if k["kty"] != "RSA" || k["use"] != "sig" || k["alg"] != "RS256" || k["n"] == "" || k["e"] == "" {
			t.Fatalf("unexpected JWK: %#v", k)
		}
		for _, privateField := range []string{"d", "p", "q", "dp", "dq", "qi"} {
			if _, ok := k[privateField]; ok {
				t.Fatalf("JWK leaked private field %q", privateField)
			}
		}
	}
}

func TestRequireCustomerRejectsInvalidTokens(t *testing.T) {
	keyA := mustKey(t)
	keyOther := mustKey(t)
	signer, err := auth.NewSigner("key-a", keyA, nil)
	if err != nil {
		t.Fatal(err)
	}
	verifier := auth.NewStaticVerifier(signer.PublicKeys(), 30*time.Second)

	app := fiber.New()
	app.Get("/protected", auth.RequireCustomer(verifier), func(c fiber.Ctx) error {
		claims, ok := auth.ClaimsFromContext(c.Context())
		if !ok {
			return c.SendStatus(500)
		}
		return c.JSON(fiber.Map{"sub": claims.Sub, "sid": claims.Sid})
	})

	now := time.Now().UTC()
	userID := uuid.New()
	sessionID := uuid.New()
	validToken, _, err := signer.Sign(userID, sessionID, now, now.Add(10*time.Minute))
	if err != nil {
		t.Fatal(err)
	}

	// Valid request succeeds and ignores forged identity headers.
	req := httptest.NewRequest("GET", "/protected", nil)
	req.Header.Set("Authorization", "Bearer "+validToken)
	req.Header.Set("X-User-ID", uuid.NewString())
	req.Header.Set("X-Customer-ID", uuid.NewString())
	resp, err := app.Test(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(string(body), userID.String()) {
		t.Fatalf("expected 200 with user %s, got %d %s", userID, resp.StatusCode, body)
	}

	// Tampered payload
	parts := strings.Split(validToken, ".")
	tamperedPayload := base64.RawURLEncoding.EncodeToString([]byte(`{"sub":"` + uuid.NewString() + `","sid":"` + sessionID.String() + `","jti":"` + uuid.NewString() + `","iss":"blinkut","aud":"blinkut-api","role":"customer","iat":` + jsonNumber(now.Unix()) + `,"exp":` + jsonNumber(now.Add(10*time.Minute).Unix()) + `}`))
	tampered := parts[0] + "." + tamperedPayload + "." + parts[2]

	baseClaims := func() map[string]any {
		return map[string]any{
			"sub":  userID.String(),
			"sid":  sessionID.String(),
			"jti":  uuid.NewString(),
			"iss":  "blinkut",
			"aud":  "blinkut-api",
			"role": "customer",
			"iat":  now.Unix(),
			"exp":  now.Add(10 * time.Minute).Unix(),
		}
	}
	baseHeader := func() map[string]any {
		return map[string]any{"alg": "RS256", "typ": "JWT", "kid": "key-a"}
	}

	hs256 := makeRawJWT(t, map[string]any{"alg": "HS256", "typ": "JWT", "kid": "key-a"}, baseClaims(), func(input string) []byte {
		mac := hmac.New(sha256.New, []byte("secret"))
		mac.Write([]byte(input))
		return mac.Sum(nil)
	})
	algNone := makeRawJWT(t, map[string]any{"alg": "none", "typ": "JWT", "kid": "key-a"}, baseClaims(), func(string) []byte { return nil })

	wrongAudClaims := baseClaims()
	wrongAudClaims["aud"] = "other-api"
	wrongAud := makeRawJWT(t, baseHeader(), wrongAudClaims, signRS256(t, keyA))

	wrongIssClaims := baseClaims()
	wrongIssClaims["iss"] = "evil"
	wrongIss := makeRawJWT(t, baseHeader(), wrongIssClaims, signRS256(t, keyA))

	wrongRoleClaims := baseClaims()
	wrongRoleClaims["role"] = "admin"
	wrongRole := makeRawJWT(t, baseHeader(), wrongRoleClaims, signRS256(t, keyA))

	expiredClaims := baseClaims()
	expiredClaims["exp"] = now.Add(-2 * time.Minute).Unix()
	expired := makeRawJWT(t, baseHeader(), expiredClaims, signRS256(t, keyA))

	wrongKey := makeRawJWT(t, baseHeader(), baseClaims(), signRS256(t, keyOther))
	unknownKid := makeRawJWT(t, map[string]any{"alg": "RS256", "typ": "JWT", "kid": "unknown-kid"}, baseClaims(), signRS256(t, keyA))

	cases := []struct {
		name   string
		header string
	}{
		{"missing auth header", ""},
		{"basic scheme", "Basic dXNlcjpwYXNz"},
		{"tampered payload", "Bearer " + tampered},
		{"HS256 alg", "Bearer " + hs256},
		{"none alg", "Bearer " + algNone},
		{"wrong audience", "Bearer " + wrongAud},
		{"wrong issuer", "Bearer " + wrongIss},
		{"wrong role", "Bearer " + wrongRole},
		{"expired", "Bearer " + expired},
		{"wrong signing key", "Bearer " + wrongKey},
		{"unknown kid", "Bearer " + unknownKid},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest("GET", "/protected", nil)
			if tc.header != "" {
				req.Header.Set("Authorization", tc.header)
			}
			resp, err := app.Test(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != 401 {
				t.Fatalf("%s: want 401, got %d", tc.name, resp.StatusCode)
			}
		})
	}
}

func jsonNumber(n int64) string {
	b, _ := json.Marshal(n)
	return string(b)
}

func TestJWKSVerifierRefreshCoalescingOutageAndRotation(t *testing.T) {
	keyA := mustKey(t)
	keyB := mustKey(t)
	signerA, _ := auth.NewSigner("key-a", keyA, nil)
	signerAB, _ := auth.NewSigner("key-a", keyA, map[string]*rsa.PublicKey{"key-b": &keyB.PublicKey})
	signerBA, _ := auth.NewSigner("key-b", keyB, map[string]*rsa.PublicKey{"key-a": &keyA.PublicKey})
	signerB, _ := auth.NewSigner("key-b", keyB, nil)

	var (
		mu          sync.RWMutex
		currentJWKS = signerA.JWKS()
		failJWKS    bool
		fetchCount  atomic.Int32
		evilHits    atomic.Int32
	)
	jwksServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fetchCount.Add(1)
		mu.RLock()
		fail := failJWKS
		doc := currentJWKS
		mu.RUnlock()
		if fail {
			w.WriteHeader(500)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(doc)
	}))
	defer jwksServer.Close()

	evilServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		evilHits.Add(1)
		w.WriteHeader(200)
	}))
	defer evilServer.Close()

	clockNow := time.Now().UTC()
	var clockMu sync.Mutex
	getNow := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return clockNow
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		clockNow = clockNow.Add(d)
		clockMu.Unlock()
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	verifier := auth.NewJWKSVerifier(ctx, auth.VerifierConfig{
		JWKSURL:            jwksServer.URL,
		RefreshInterval:    time.Hour,
		MinRefreshInterval: 500 * time.Millisecond,
		HTTPTimeout:        2 * time.Second,
		ClockSkew:          30 * time.Second,
		Now:                getNow,
	})

	now := getNow()
	tokA, _, _ := signerA.Sign(uuid.New(), uuid.New(), now, now.Add(10*time.Minute))
	if _, err := verifier.Verify(ctx, tokA); err != nil {
		t.Fatalf("expected key-a token to verify: %v", err)
	}
	if got := fetchCount.Load(); got != 1 {
		t.Fatalf("expected 1 startup fetch, got %d", got)
	}

	// Never fetch URL supplied inside JWT header (jku/x5u).
	jkuTok := makeRawJWT(t, map[string]any{
		"alg": "RS256", "typ": "JWT", "kid": "evil-kid",
		"jku": evilServer.URL, "x5u": evilServer.URL,
	}, map[string]any{
		"sub": uuid.NewString(), "sid": uuid.NewString(), "jti": uuid.NewString(),
		"iss": "blinkut", "aud": "blinkut-api", "role": "customer",
		"iat": now.Unix(), "exp": now.Add(10 * time.Minute).Unix(),
	}, signRS256(t, keyB))
	if _, err := verifier.Verify(ctx, jkuTok); err == nil {
		t.Fatal("expected unknown kid with jku to fail")
	}
	if evilHits.Load() != 0 {
		t.Fatalf("verifier fetched JWT-supplied URL %d times", evilHits.Load())
	}

	// Coalesce and rate-limit unknown kid refreshes.
	advance(time.Second)
	before := fetchCount.Load()
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = verifier.Verify(ctx, jkuTok)
		}()
	}
	wg.Wait()
	if diff := fetchCount.Load() - before; diff != 1 {
		t.Fatalf("expected 1 coalesced fetch for 20 unknown-kid requests, got %d", diff)
	}
	// Immediate follow-up within MinRefreshInterval must not hit JWKS again.
	_, _ = verifier.Verify(ctx, jkuTok)
	if diff := fetchCount.Load() - before; diff != 1 {
		t.Fatalf("expected rate-limited unknown-kid not to refetch, got %d fetches", diff)
	}

	// Outage keeps verifying last good keys (key-a).
	mu.Lock()
	failJWKS = true
	mu.Unlock()
	if _, err := verifier.Verify(ctx, tokA); err != nil {
		t.Fatalf("expected last good key-a to keep working during outage: %v", err)
	}

	// Rotation: publish A+B while signing with A, then sign with B, then B only.
	mu.Lock()
	failJWKS = false
	currentJWKS = signerAB.JWKS()
	mu.Unlock()
	advance(time.Second)

	tokB, _, _ := signerBA.Sign(uuid.New(), uuid.New(), now, now.Add(10*time.Minute))
	if _, err := verifier.Verify(ctx, tokB); err != nil {
		t.Fatalf("expected unknown-kid refresh to pick up key-b: %v", err)
	}
	if _, err := verifier.Verify(ctx, tokA); err != nil {
		t.Fatalf("expected key-a still valid during A+B overlap: %v", err)
	}

	// Remove A from JWKS and wait for refresh (trigger via another unknown kid after cooldown).
	mu.Lock()
	currentJWKS = signerB.JWKS()
	mu.Unlock()
	advance(time.Second)
	_, _ = verifier.Verify(ctx, jkuTok)
	if _, err := verifier.Verify(ctx, tokB); err != nil {
		t.Fatalf("expected key-b valid after removing key-a: %v", err)
	}
	if _, err := verifier.Verify(ctx, tokA); err == nil {
		t.Fatal("expected key-a rejected after removal from JWKS")
	}
}

func TestJWKSVerifierNoUsableKeysRefusesProtectedRequests(t *testing.T) {
	var ready atomic.Bool
	keyA := mustKey(t)
	signerA, _ := auth.NewSigner("key-a", keyA, nil)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !ready.Load() {
			w.WriteHeader(503)
			return
		}
		json.NewEncoder(w).Encode(signerA.JWKS())
	}))
	defer srv.Close()

	clockNow := time.Now().UTC()
	var clockMu sync.Mutex
	getNow := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return clockNow
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	verifier := auth.NewJWKSVerifier(ctx, auth.VerifierConfig{
		JWKSURL:            srv.URL,
		RefreshInterval:    time.Hour,
		MinRefreshInterval: 100 * time.Millisecond,
		HTTPTimeout:        time.Second,
		ClockSkew:          30 * time.Second,
		Now:                getNow,
	})
	app := fiber.New()
	app.Get("/protected", auth.RequireCustomer(verifier), func(c fiber.Ctx) error {
		return c.SendStatus(200)
	})

	now := time.Now().UTC()
	tok, _, _ := signerA.Sign(uuid.New(), uuid.New(), now, now.Add(10*time.Minute))

	req := httptest.NewRequest("GET", "/protected", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err := app.Test(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 503 {
		t.Fatalf("expected 503 with no usable keys, got %d", resp.StatusCode)
	}

	// Once JWKS recovers and cooldown elapses, protected request succeeds.
	ready.Store(true)
	clockMu.Lock()
	clockNow = clockNow.Add(time.Second)
	clockMu.Unlock()
	req = httptest.NewRequest("GET", "/protected", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err = app.Test(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("expected 200 after JWKS recovery, got %d", resp.StatusCode)
	}
}

func TestInternalAuthAllowlistAndSecrets(t *testing.T) {
	keyA := mustKey(t)
	signerA, _ := auth.NewSigner("key-a", keyA, nil)
	now := time.Now().UTC()
	customerTok, _, _ := signerA.Sign(uuid.New(), uuid.New(), now, now.Add(10*time.Minute))

	ia := auth.NewInternalAuth(map[string]string{
		"gateway":  "gw-secret-123",
		"checkout": "co-secret-456",
		"empty":    "",
	})

	app := fiber.New()
	app.Post("/internal/eval/seed", ia.Allow("gateway"), func(c fiber.Ctx) error {
		return c.SendStatus(200)
	})

	cases := []struct {
		name    string
		headers map[string]string
		want    int
	}{
		{
			name:    "allowlisted caller with valid secret",
			headers: map[string]string{auth.HeaderServiceName: "gateway", auth.HeaderInternalSecret: "gw-secret-123"},
			want:    200,
		},
		{
			name:    "customer JWT alone is refused",
			headers: map[string]string{"Authorization": "Bearer " + customerTok},
			want:    401,
		},
		{
			name:    "missing secret",
			headers: map[string]string{auth.HeaderServiceName: "gateway"},
			want:    401,
		},
		{
			name:    "wrong secret",
			headers: map[string]string{auth.HeaderServiceName: "gateway", auth.HeaderInternalSecret: "wrong"},
			want:    401,
		},
		{
			name:    "authenticated caller not in allowlist",
			headers: map[string]string{auth.HeaderServiceName: "checkout", auth.HeaderInternalSecret: "co-secret-456"},
			want:    403,
		},
		{
			name:    "unknown caller",
			headers: map[string]string{auth.HeaderServiceName: "rogue", auth.HeaderInternalSecret: "gw-secret-123"},
			want:    401,
		},
		{
			name:    "empty configured secret fails closed",
			headers: map[string]string{auth.HeaderServiceName: "empty", auth.HeaderInternalSecret: ""},
			want:    401,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest("POST", "/internal/eval/seed", nil)
			for k, v := range tc.headers {
				req.Header.Set(k, v)
			}
			resp, err := app.Test(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != tc.want {
				t.Fatalf("%s: want %d, got %d", tc.name, tc.want, resp.StatusCode)
			}
		})
	}
}
