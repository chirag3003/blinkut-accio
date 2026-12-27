package main

import (
	"cmp"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"time"

	"blinkut/internal/auth"
	"blinkut/internal/config"
	"blinkut/internal/telemetry"

	"github.com/gofiber/fiber/v3"
	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"
)

const defaultAllowedOrigin = "http://localhost:3000"

// signInConfig holds Flow 01 sign-in and session policy. Defaults follow the flow.
type signInConfig struct {
	OTPTTL                  time.Duration // OTP_TTL
	ResendCooldown          time.Duration // OTP_RESEND_COOLDOWN
	LimitWindow             time.Duration // OTP_LIMIT_WINDOW
	MaxFailures             int           // OTP_MAX_ATTEMPTS
	PhoneLimit              int           // OTP_PHONE_LIMIT
	IPLimit                 int           // OTP_IP_LIMIT
	RefreshTTL              time.Duration // REFRESH_TOKEN_TTL, absolute session lifetime
	AccessTTL               time.Duration // JWT_ACCESS_TTL
	StoreTimeout            time.Duration // AUTH_STORE_TIMEOUT, per Redis or PostgreSQL step
	RevocationSyncInterval  time.Duration // REVOCATION_SYNC_INTERVAL
	RevocationRetryInterval time.Duration // REVOCATION_RETRY_INTERVAL
	AllowedOrigin           string        // ALLOWED_ORIGIN, permitted frontend origin for cookie refresh
	MockEnabled             bool          // MOCK_OTP_ENABLED
	MockCode                string        // MOCK_OTP_CODE
	// secret keys OTP and phone digests (OTP_HMAC_SECRET). Replicas share it.
	secret []byte
}

func loadSignInConfig(base config.Config) (signInConfig, error) {
	c := signInConfig{AccessTTL: base.JWTAccessTTL, MockCode: cmp.Or(os.Getenv("MOCK_OTP_CODE"), "123456")}
	var err error
	for key, d := range map[string]struct {
		dst *time.Duration
		def time.Duration
	}{
		"OTP_TTL":                   {&c.OTPTTL, 5 * time.Minute},
		"OTP_RESEND_COOLDOWN":       {&c.ResendCooldown, 30 * time.Second},
		"OTP_LIMIT_WINDOW":          {&c.LimitWindow, 15 * time.Minute},
		"REFRESH_TOKEN_TTL":         {&c.RefreshTTL, 30 * 24 * time.Hour},
		"AUTH_STORE_TIMEOUT":        {&c.StoreTimeout, 2 * time.Second},
		"REVOCATION_SYNC_INTERVAL":  {&c.RevocationSyncInterval, 5 * time.Second},
		"REVOCATION_RETRY_INTERVAL": {&c.RevocationRetryInterval, 200 * time.Millisecond},
	} {
		if *d.dst, err = config.Duration(key, d.def); err != nil {
			return signInConfig{}, err
		}
	}
	for key, n := range map[string]struct {
		dst *int
		def int
	}{
		"OTP_MAX_ATTEMPTS": {&c.MaxFailures, 3},
		"OTP_PHONE_LIMIT":  {&c.PhoneLimit, 5},
		"OTP_IP_LIMIT":     {&c.IPLimit, 30},
	} {
		if *n.dst, err = config.PositiveInt(key, n.def); err != nil {
			return signInConfig{}, err
		}
	}
	if c.AllowedOrigin, err = parseOrigin(cmp.Or(os.Getenv("ALLOWED_ORIGIN"), defaultAllowedOrigin)); err != nil {
		return signInConfig{}, fmt.Errorf("ALLOWED_ORIGIN: %w", err)
	}
	if c.MockEnabled, err = config.Bool("MOCK_OTP_ENABLED", false); err != nil {
		return signInConfig{}, err
	}
	if !isOTP(c.MockCode) {
		return signInConfig{}, errors.New("MOCK_OTP_CODE must be six digits")
	}
	secret, err := config.Secret("OTP_HMAC_SECRET")
	if err != nil {
		return signInConfig{}, err
	}
	c.secret = []byte(secret)
	if len(c.secret) < 32 {
		return signInConfig{}, errors.New("OTP_HMAC_SECRET must be set to at least 32 bytes")
	}
	return c, nil
}

// parseOrigin validates and normalizes a browser origin (scheme://host[:port]).
func parseOrigin(raw string) (string, error) {
	if raw == "" || strings.TrimSpace(raw) != raw {
		return "", errors.New("must be an origin of the form scheme://host[:port]")
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") ||
		u.Host == "" || u.Hostname() == "" || u.User != nil ||
		u.Path != "" || u.RawPath != "" || u.RawQuery != "" || u.Fragment != "" ||
		strings.HasSuffix(raw, "/") || strings.Contains(raw, "?") || strings.Contains(raw, "#") {
		return "", errors.New("must be an origin of the form scheme://host[:port]")
	}
	return strings.ToLower(u.Scheme) + "://" + strings.ToLower(u.Host), nil
}

// signIn serves the Flow 01 authentication routes. Codes live in otp.go,
// accounts and sessions in session.go, refresh in refresh.go, logout in
// logout.go, revocation in revocation.go, and tokens and cookies in tokens.go.
type signIn struct {
	cfg             signInConfig
	redis           *goredis.Client
	pool            *pgxpool.Pool
	signer          *auth.Signer
	revocations     *revocationStore
	requireCustomer fiber.Handler
	proxies         trustedProxies
}

func (s *signIn) register(app *fiber.App) {
	app.Post("/api/auth/otp/request", s.requestOTP)
	app.Post("/api/auth/otp/verify", s.verifyOTP)
	app.Post("/api/auth/refresh", s.refresh)
	app.Post("/api/auth/logout", s.requireCustomer, s.logout)
	app.Post("/api/auth/logout-all", s.requireCustomer, s.logoutAll)
}

func unavailable(c fiber.Ctx, message string, err error) error {
	telemetry.Logger(c.Context()).Error(message, "error", err)
	return errorResponse(c, fiber.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
}

func errorResponse(c fiber.Ctx, status int, code string) error {
	c.Set("Cache-Control", "no-store")
	return c.Status(status).JSON(fiber.Map{"code": code})
}
