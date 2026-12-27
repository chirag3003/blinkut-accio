package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"blinkut/internal/auth"
	"blinkut/internal/config"

	"github.com/gofiber/fiber/v3"
	"github.com/google/uuid"
)

func TestLoadSignInConfigDefaultsAndValidation(t *testing.T) {
	base := config.Config{JWTAccessTTL: 15 * time.Minute}

	t.Setenv("OTP_HMAC_SECRET", "")
	if _, err := loadSignInConfig(base); err == nil {
		t.Fatal("expected error when OTP_HMAC_SECRET is missing")
	}

	t.Setenv("OTP_HMAC_SECRET", "too-short")
	if _, err := loadSignInConfig(base); err == nil {
		t.Fatal("expected error when OTP_HMAC_SECRET is shorter than 32 bytes")
	}

	t.Setenv("OTP_HMAC_SECRET", "0123456789abcdef0123456789abcdef")
	t.Setenv("MOCK_OTP_CODE", "12345")
	if _, err := loadSignInConfig(base); err == nil {
		t.Fatal("expected error when MOCK_OTP_CODE is not 6 digits")
	}

	t.Setenv("MOCK_OTP_CODE", "004200")
	cfg, err := loadSignInConfig(base)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.OTPTTL != 5*time.Minute || cfg.ResendCooldown != 30*time.Second ||
		cfg.LimitWindow != 15*time.Minute || cfg.MaxFailures != 3 ||
		cfg.PhoneLimit != 5 || cfg.IPLimit != 30 ||
		cfg.RefreshTTL != 30*24*time.Hour || cfg.MockEnabled || cfg.MockCode != "004200" {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
}

func TestLoadSignInConfigSecretFile(t *testing.T) {
	base := config.Config{JWTAccessTTL: 15 * time.Minute}
	const secret32 = "0123456789abcdef0123456789abcdef"

	write := func(name, body string) string {
		path := filepath.Join(t.TempDir(), name)
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}

	t.Setenv("OTP_HMAC_SECRET", "")
	t.Setenv("OTP_HMAC_SECRET_FILE", write("short", secret32[:31]+"\n"))
	if _, err := loadSignInConfig(base); err == nil {
		t.Fatal("expected error for 31-byte secret with trailing newline")
	}

	t.Setenv("OTP_HMAC_SECRET_FILE", write("valid", secret32+"\n"))
	cfg, err := loadSignInConfig(base)
	if err != nil {
		t.Fatalf("loadSignInConfig from file: %v", err)
	}
	if string(cfg.secret) != secret32 {
		t.Fatalf("secret = %q, want %q", cfg.secret, secret32)
	}

	t.Setenv("OTP_HMAC_SECRET", secret32)
	if _, err := loadSignInConfig(base); err == nil || !strings.Contains(err.Error(), "OTP_HMAC_SECRET_FILE") {
		t.Fatalf("expected conflict error, got %v", err)
	}
}

func TestRefreshTokenFormatAndDigest(t *testing.T) {
	token, digest, err := newRefreshToken()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		t.Fatalf("token is not base64url: %v", err)
	}
	if len(raw) != 32 {
		t.Fatalf("raw token length = %d; want 32", len(raw))
	}
	want := sha256.Sum256([]byte(token))
	if !bytes.Equal(digest, want[:]) {
		t.Fatal("digest does not match SHA-256 of cookie value")
	}
}

func TestIssueAccessTokenCapsAtSessionExpiry(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := auth.NewSigner("k1", key, nil)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	sessionExpiry := now.Add(2 * time.Minute)
	resp, err := issueAccessToken(signer, 15*time.Minute, uuid.New(), uuid.New(), now, sessionExpiry)
	if err != nil {
		t.Fatal(err)
	}
	if resp.TokenType != "Bearer" {
		t.Fatalf("token_type = %q; want Bearer", resp.TokenType)
	}
	if resp.ExpiresIn != 120 {
		t.Fatalf("expires_in = %d; want 120", resp.ExpiresIn)
	}
}

func TestLoadSignInConfigAllowedOriginAndRevocationIntervals(t *testing.T) {
	base := config.Config{JWTAccessTTL: 15 * time.Minute}
	t.Setenv("OTP_HMAC_SECRET", "0123456789abcdef0123456789abcdef")

	cfg, err := loadSignInConfig(base)
	if err != nil {
		t.Fatalf("default config: %v", err)
	}
	if cfg.AllowedOrigin != "http://localhost:3000" {
		t.Fatalf("default AllowedOrigin = %q; want http://localhost:3000", cfg.AllowedOrigin)
	}
	if cfg.RevocationSyncInterval != 5*time.Second || cfg.RevocationRetryInterval != 200*time.Millisecond {
		t.Fatalf("unexpected revocation intervals: sync=%s retry=%s", cfg.RevocationSyncInterval, cfg.RevocationRetryInterval)
	}

	t.Setenv("ALLOWED_ORIGIN", "HTTPS://Shop.Blinkut.IN:8443")
	cfg, err = loadSignInConfig(base)
	if err != nil {
		t.Fatalf("valid mixed-case origin: %v", err)
	}
	if cfg.AllowedOrigin != "https://shop.blinkut.in:8443" {
		t.Fatalf("normalized AllowedOrigin = %q; want https://shop.blinkut.in:8443", cfg.AllowedOrigin)
	}

	for _, bad := range []string{"*", "null", "ftp://example.com", "https://example.com/", "https://example.com/app", "https://user@example.com", "https://example.com?a=1", "example.com"} {
		t.Setenv("ALLOWED_ORIGIN", bad)
		if _, err := loadSignInConfig(base); err == nil {
			t.Fatalf("expected error for invalid ALLOWED_ORIGIN %q", bad)
		}
	}
}

func TestClearRefreshCookieEmitsMaxAgeZeroAndOriginalPath(t *testing.T) {
	app := fiber.New()
	app.Post("/clear", func(c fiber.Ctx) error {
		clearRefreshCookie(c)
		return c.SendStatus(fiber.StatusUnauthorized)
	})
	resp, err := app.Test(httptest.NewRequest("POST", "/clear", nil))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	raw := strings.ToLower(resp.Header.Get("Set-Cookie"))
	for _, want := range []string{"refresh_token=;", "path=/api/auth", "max-age=0", "httponly", "secure", "samesite=strict"} {
		if !strings.Contains(raw, want) {
			t.Fatalf("Set-Cookie %q missing %q", resp.Header.Get("Set-Cookie"), want)
		}
	}
}

func TestCheckOriginRejectsMissingMismatchedAndDuplicateOrigins(t *testing.T) {
	s := &signIn{cfg: signInConfig{AllowedOrigin: "https://shop.blinkut.in"}}
	app := fiber.New()
	app.Post("/refresh", func(c fiber.Ctx) error {
		if !s.originAllowed(c) {
			return errorResponse(c, fiber.StatusForbidden, "FORBIDDEN_ORIGIN")
		}
		return c.SendStatus(fiber.StatusOK)
	})

	cases := []struct {
		name    string
		origins []string
		want    int
	}{
		{"missing", nil, fiber.StatusForbidden},
		{"null", []string{"null"}, fiber.StatusForbidden},
		{"wrong host", []string{"https://evil.example"}, fiber.StatusForbidden},
		{"wrong scheme", []string{"http://shop.blinkut.in"}, fiber.StatusForbidden},
		{"trailing slash", []string{"https://shop.blinkut.in/"}, fiber.StatusForbidden},
		{"duplicate", []string{"https://shop.blinkut.in", "https://evil.example"}, fiber.StatusForbidden},
		{"exact", []string{"https://shop.blinkut.in"}, fiber.StatusOK},
		{"case-normalized", []string{"HTTPS://Shop.Blinkut.IN"}, fiber.StatusOK},
	}
	for _, tc := range cases {
		req := httptest.NewRequest("POST", "/refresh", nil)
		for _, o := range tc.origins {
			req.Header.Add("Origin", o)
		}
		resp, err := app.Test(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != tc.want {
			t.Fatalf("%s: got %d, want %d", tc.name, resp.StatusCode, tc.want)
		}
	}
}

type stubRevocationChecker func(ctx context.Context, sid string) error

func (f stubRevocationChecker) check(ctx context.Context, sid string) error { return f(ctx, sid) }

func TestRequireCustomerSessionHandlesActiveRevokedAndUnavailable(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := auth.NewSigner("k1", key, nil)
	if err != nil {
		t.Fatal(err)
	}
	verifier := auth.NewStaticVerifier(signer.PublicKeys(), 30*time.Second)
	now := time.Now().UTC()
	uid, sid := uuid.New(), uuid.New()
	tok, _, err := signer.Sign(uid, sid, now, now.Add(5*time.Minute))
	if err != nil {
		t.Fatal(err)
	}

	var checkErr error
	var checkedSID string
	app := fiber.New()
	app.Get("/protected", requireCustomerSession(verifier, stubRevocationChecker(func(_ context.Context, s string) error {
		checkedSID = s
		return checkErr
	})), func(c fiber.Ctx) error {
		claims, ok := auth.ClaimsFromContext(c.Context())
		if !ok || claims.Sub != uid.String() || claims.Sid != sid.String() {
			t.Errorf("missing verified claims: %+v %v", claims, ok)
		}
		return c.SendStatus(fiber.StatusOK)
	})

	cases := []struct {
		name   string
		header string
		err    error
		want   int
	}{
		{"missing bearer", "", nil, fiber.StatusUnauthorized},
		{"tampered token", "Bearer " + tok + "x", nil, fiber.StatusUnauthorized},
		{"revoked", "Bearer " + tok, errSessionRevoked, fiber.StatusUnauthorized},
		{"unavailable", "Bearer " + tok, errRevocationUnavailable, fiber.StatusServiceUnavailable},
		{"active", "Bearer " + tok, nil, fiber.StatusOK},
	}
	for _, tc := range cases {
		checkErr = tc.err
		checkedSID = ""
		req := httptest.NewRequest("GET", "/protected", nil)
		if tc.header != "" {
			req.Header.Set("Authorization", tc.header)
		}
		resp, err := app.Test(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != tc.want {
			t.Fatalf("%s: got %d, want %d", tc.name, resp.StatusCode, tc.want)
		}
		if tc.want != fiber.StatusUnauthorized || tc.err != nil {
			if checkedSID != sid.String() {
				t.Fatalf("%s: checkedSID = %q, want %q", tc.name, checkedSID, sid.String())
			}
		}
	}
}
