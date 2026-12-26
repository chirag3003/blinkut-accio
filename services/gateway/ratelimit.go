package main

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"math"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"blinkut/internal/auth"
	"blinkut/internal/config"
	"blinkut/internal/resilience"
	"blinkut/internal/telemetry"

	"github.com/gofiber/fiber/v3"
	goredis "github.com/redis/go-redis/v9"
)

var (
	//go:embed scripts/token_bucket.lua
	tokenBucketSource string
	tokenBucketScript = goredis.NewScript(tokenBucketSource)
)

type limitKeyKind int

const (
	keyCustomer limitKeyKind = iota // verified JWT sub
	keyClientIP                     // connection IP or trusted proxy X-Forwarded-For
)

type tokenBudget struct {
	rate  float64 // tokens per second
	burst int     // maximum bucket capacity
}

type routePolicy struct {
	name     string       // Redis key namespace and lookup name
	routes   []string     // routes governed by this budget
	key      limitKeyKind // keyCustomer or keyClientIP
	budget   tokenBudget  // distributed Redis budget
	fallback *tokenBudget // bounded per-replica in-memory fallback when Redis is down (nil = fail closed 503)
}

// rateLimitConfig holds Flow 07 §§7.1–7.2 and §7.9 route budgets and proxy trust.
type rateLimitConfig struct {
	CartCheckout       tokenBudget
	Orders             tokenBudget
	Catalog            tokenBudget
	CatalogFallback    tokenBudget
	FallbackMaxEntries int
	StoreTimeout       time.Duration
	FallbackAfter      time.Duration // how long a route with a fallback waits for Redis
	TrustedProxies     trustedProxies
}

func loadRateLimitConfig() (rateLimitConfig, error) {
	var c rateLimitConfig
	var err error
	if c.CartCheckout, err = loadBudget("RATE_LIMIT_CART_CHECKOUT", 10, 20); err != nil {
		return rateLimitConfig{}, err
	}
	if c.Orders, err = loadBudget("RATE_LIMIT_ORDERS", 2, 5); err != nil {
		return rateLimitConfig{}, err
	}
	if c.Catalog, err = loadBudget("RATE_LIMIT_CATALOG", 2000, 4000); err != nil {
		return rateLimitConfig{}, err
	}
	if c.CatalogFallback, err = loadBudget("RATE_LIMIT_CATALOG_FALLBACK", 200, 400); err != nil {
		return rateLimitConfig{}, err
	}
	if c.FallbackMaxEntries, err = config.PositiveInt("RATE_LIMIT_FALLBACK_MAX_ENTRIES", 10000); err != nil {
		return rateLimitConfig{}, err
	}
	if c.StoreTimeout, err = config.Duration("RATE_LIMIT_STORE_TIMEOUT", 2*time.Second); err != nil {
		return rateLimitConfig{}, err
	}
	if c.FallbackAfter, err = config.Duration("RATE_LIMIT_FALLBACK_AFTER", 200*time.Millisecond); err != nil {
		return rateLimitConfig{}, err
	}
	if c.TrustedProxies, err = parseTrustedProxies(os.Getenv("TRUSTED_PROXIES")); err != nil {
		return rateLimitConfig{}, fmt.Errorf("TRUSTED_PROXIES: %w", err)
	}
	return c, nil
}

// policies is the single table of route, key and budget for Gateway rate limits.
// OTP routes use Flow 01 challenge/IP/phone limits in otp.go; POST /api/payments/webhook
// and POST /api/eval/setup have no Customer or IP bucket.
func (c rateLimitConfig) policies() []routePolicy {
	return []routePolicy{
		{
			name: "cart_checkout",
			routes: []string{
				"POST /api/cart/reserve",
				"GET /api/cart",
				"POST /api/cart/revalidate",
				"PATCH /api/cart/reservations/:id",
				"DELETE /api/cart/reservations/:id",
				"POST /api/checkout",
			},
			key:    keyCustomer,
			budget: c.CartCheckout,
		},
		{
			name:   "orders",
			routes: []string{"GET /api/orders/:id"},
			key:    keyCustomer,
			budget: c.Orders,
		},
		{
			name: "catalog",
			routes: []string{
				"GET /api/categories",
				"GET /api/locations",
				"GET /api/products",
				"GET /api/products/:id",
				"GET /api/stores/:storeId/products",
			},
			key:      keyClientIP,
			budget:   c.Catalog,
			fallback: &c.CatalogFallback,
		},
	}
}

func loadBudget(prefix string, defaultRate float64, defaultBurst int) (tokenBudget, error) {
	rate, err := positiveFloat(prefix+"_RATE", defaultRate)
	if err != nil {
		return tokenBudget{}, err
	}
	burst, err := config.PositiveInt(prefix+"_BURST", defaultBurst)
	if err != nil {
		return tokenBudget{}, err
	}
	return tokenBudget{rate: rate, burst: burst}, nil
}

func positiveFloat(key string, fallback float64) (float64, error) {
	s := os.Getenv(key)
	if s == "" {
		return fallback, nil
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) || f <= 0 {
		return 0, fmt.Errorf("%s must be a positive number", key)
	}
	return f, nil
}

type limitDecision struct {
	allowed      bool
	limit        int
	remaining    int
	resetAt      int64 // Unix seconds
	retryAfterMS int64
}

type bucketStore interface {
	allow(ctx context.Context, key string, b tokenBudget) (limitDecision, error)
}

type redisBucketStore struct {
	redis   *goredis.Client
	timeout time.Duration
}

func (s *redisBucketStore) allow(ctx context.Context, key string, b tokenBudget) (limitDecision, error) {
	rctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	reply, err := tokenBucketScript.Run(rctx, s.redis, []string{key}, b.rate, b.burst).Int64Slice()
	if err != nil {
		return limitDecision{}, err
	}
	if len(reply) != 4 {
		return limitDecision{}, errors.New("unexpected token bucket script reply")
	}
	return limitDecision{
		allowed:      reply[0] == 1,
		limit:        b.burst,
		remaining:    max(0, int(reply[1])),
		resetAt:      reply[2],
		retryAfterMS: reply[3],
	}, nil
}

type memoryBucketEntry struct {
	tokens float64
	last   time.Time
}

// memoryBuckets is a bounded per-replica token bucket used only for public
// catalog reads when Redis is unavailable (Flow 07 §7.9).
type memoryBuckets struct {
	mu         sync.Mutex
	maxEntries int
	now        func() time.Time
	entries    map[string]memoryBucketEntry
	ops        uint64
}

func newMemoryBuckets(maxEntries int, now func() time.Time) *memoryBuckets {
	if now == nil {
		now = func() time.Time { return time.Now().UTC() }
	}
	return &memoryBuckets{
		maxEntries: max(1, maxEntries),
		now:        now,
		entries:    make(map[string]memoryBucketEntry),
	}
}

func (m *memoryBuckets) len() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.entries)
}

func (m *memoryBuckets) allow(key string, b tokenBudget) limitDecision {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.now()
	idleTTL := time.Duration(math.Ceil((float64(b.burst) / b.rate) * float64(time.Second)))
	if idleTTL < time.Millisecond {
		idleTTL = time.Millisecond
	}

	m.ops++
	if m.ops%256 == 0 {
		m.evictInactiveLocked(now, idleTTL)
	}

	e, ok := m.entries[key]
	if !ok {
		if len(m.entries) >= m.maxEntries {
			m.evictInactiveLocked(now, idleTTL)
		}
		if len(m.entries) >= m.maxEntries {
			m.evictOldestLocked()
		}
		e = memoryBucketEntry{tokens: float64(b.burst), last: now}
	} else {
		elapsed := now.Sub(e.last).Seconds()
		if elapsed > 0 {
			e.tokens = math.Min(float64(b.burst), e.tokens+elapsed*b.rate)
		}
		e.last = now
	}

	var allowed bool
	var retryAfterMS int64
	if e.tokens >= 1 {
		allowed = true
		e.tokens--
	} else {
		retryAfterMS = max(int64(1), int64(math.Ceil(((1-e.tokens)/b.rate)*1000)))
	}
	m.entries[key] = e

	fullRefillS := (float64(b.burst) - e.tokens) / b.rate
	nowFloat := float64(now.Unix()) + float64(now.Nanosecond())/1e9
	resetAt := int64(math.Ceil(nowFloat + fullRefillS))
	if !allowed {
		minReset := now.Unix() + int64(seconds(retryAfterMS))
		if resetAt < minReset {
			resetAt = minReset
		}
	}
	return limitDecision{
		allowed:      allowed,
		limit:        b.burst,
		remaining:    max(0, int(math.Floor(e.tokens))),
		resetAt:      resetAt,
		retryAfterMS: retryAfterMS,
	}
}

func (m *memoryBuckets) evictInactiveLocked(now time.Time, idleTTL time.Duration) {
	for k, e := range m.entries {
		if now.Sub(e.last) >= idleTTL {
			delete(m.entries, k)
		}
	}
}

func (m *memoryBuckets) evictOldestLocked() {
	var oldestKey string
	var oldestTime time.Time
	first := true
	for k, e := range m.entries {
		if first || e.last.Before(oldestTime) {
			oldestKey, oldestTime, first = k, e.last, false
		}
	}
	if !first {
		delete(m.entries, oldestKey)
	}
}

type rateLimiter struct {
	store    bucketStore
	proxies  trustedProxies
	policies map[string]routePolicy
	fallback *memoryBuckets
	patience time.Duration // for a store that has a fallback
	degraded atomic.Bool
	// circuit keeps the reads that have a fallback from waiting for a failed
	// store. The others are refused either way.
	circuit *resilience.Breaker
}

func newRateLimiter(cfg rateLimitConfig, redis *goredis.Client) (*rateLimiter, error) {
	return newRateLimiterWithStore(cfg, &redisBucketStore{redis: redis, timeout: cfg.StoreTimeout})
}

func newRateLimiterWithStore(cfg rateLimitConfig, store bucketStore) (*rateLimiter, error) {
	policies := make(map[string]routePolicy)
	for _, p := range cfg.policies() {
		policies[p.name] = p
	}
	circuit, err := resilience.NewBreaker(resilience.GatewayRateLimits)
	if err != nil {
		return nil, err
	}
	return &rateLimiter{
		circuit:  circuit,
		store:    store,
		proxies:  cfg.TrustedProxies,
		policies: policies,
		fallback: newMemoryBuckets(cfg.FallbackMaxEntries, nil),
		patience: cfg.FallbackAfter,
	}, nil
}

func (rl *rateLimiter) middleware(policyName string) fiber.Handler {
	p, ok := rl.policies[policyName]
	if !ok {
		panic("unknown rate limit policy: " + policyName)
	}
	return func(c fiber.Ctx) error {
		ctx := c.Context()
		var subject string
		switch p.key {
		case keyCustomer:
			claims, ok := auth.ClaimsFromContext(ctx)
			if !ok || claims.Sub == "" {
				return errorResponse(c, fiber.StatusUnauthorized, "UNAUTHORIZED")
			}
			subject = claims.Sub
		case keyClientIP:
			subject = rl.proxies.clientIP(c)
		}

		bucketKey := "ratelimit:" + p.name + ":" + subject
		decision, err := rl.allow(ctx, bucketKey, p)
		if err != nil {
			if p.fallback == nil {
				telemetry.Logger(ctx).Warn("rate limit store unavailable", "policy", p.name, "error", err)
				return errorResponse(c, fiber.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
			}
			if !rl.degraded.Swap(true) {
				telemetry.Logger(ctx).Warn("rate limiter using in-memory fallback", "policy", p.name, "error", err)
			}
			decision = rl.fallback.allow(bucketKey, *p.fallback)
		} else if p.fallback != nil && rl.degraded.Swap(false) {
			telemetry.Logger(ctx).Info("rate limiter restored Redis backend", "policy", p.name)
		}

		if !decision.allowed {
			writeRateLimitHeaders(c, decision)
			c.Set("Retry-After", strconv.Itoa(seconds(decision.retryAfterMS)))
			return errorResponse(c, fiber.StatusTooManyRequests, "RATE_LIMIT_EXCEEDED")
		}

		nextErr := c.Next()
		// Set after c.Next so proxied responses cannot overwrite rate-limit headers.
		writeRateLimitHeaders(c, decision)
		return nextErr
	}
}

func (rl *rateLimiter) allow(ctx context.Context, key string, p routePolicy) (decision limitDecision, err error) {
	if p.fallback == nil {
		return rl.store.allow(ctx, key, p.budget)
	}
	err = rl.circuit.Do(ctx, func() (int, error) {
		ctx, cancel := context.WithTimeout(ctx, rl.patience)
		defer cancel()
		decision, err = rl.store.allow(ctx, key, p.budget)
		return 0, err
	})
	return decision, err
}

func writeRateLimitHeaders(c fiber.Ctx, d limitDecision) {
	c.Set("X-RateLimit-Limit", strconv.Itoa(d.limit))
	c.Set("X-RateLimit-Remaining", strconv.Itoa(d.remaining))
	c.Set("X-RateLimit-Reset", strconv.FormatInt(d.resetAt, 10))
}
