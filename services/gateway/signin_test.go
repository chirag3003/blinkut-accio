package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"testing"
	"time"

	"blinkut/internal/auth"
	"blinkut/internal/config"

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
	key, err := auth.GenerateRSAKey()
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
