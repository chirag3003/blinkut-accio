package auth

import (
	"context"
	"crypto/rsa"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
)

const (
	DefaultJWKSRefreshInterval = 5 * time.Minute
	DefaultUnknownKeyCooldown  = 10 * time.Second
	maxJWKSBodyBytes           = 256 * 1024
)

type VerifierConfig struct {
	JWKSURL            string
	RefreshInterval    time.Duration
	MinRefreshInterval time.Duration
	HTTPTimeout        time.Duration
	ClockSkew          time.Duration
	HTTPClient         *http.Client
	Now                func() time.Time
}

type Verifier struct {
	ctx                context.Context
	jwksURL            string
	client             *http.Client
	minRefreshInterval time.Duration
	clockSkew          time.Duration
	now                func() time.Time

	mu                 sync.RWMutex
	keys               map[string]*rsa.PublicKey
	lastDemandRefresh  time.Time
	group              singleflight.Group
}

func NewStaticVerifier(keys map[string]*rsa.PublicKey, clockSkew time.Duration) *Verifier {
	copied := make(map[string]*rsa.PublicKey, len(keys))
	maps.Copy(copied, keys)
	if clockSkew < 0 {
		clockSkew = 0
	}
	return &Verifier{
		clockSkew: clockSkew,
		now:       time.Now,
		keys:      copied,
	}
}

// NewJWKSVerifier loads the trusted JWKS URL on startup and refreshes it
// periodically until ctx is canceled. Startup failure is non-fatal so services
// can boot before the Gateway; protected requests are rejected until usable
// keys are loaded.
func NewJWKSVerifier(ctx context.Context, cfg VerifierConfig) *Verifier {
	if cfg.RefreshInterval <= 0 {
		cfg.RefreshInterval = DefaultJWKSRefreshInterval
	}
	if cfg.MinRefreshInterval <= 0 {
		cfg.MinRefreshInterval = DefaultUnknownKeyCooldown
	}
	if cfg.HTTPTimeout <= 0 {
		cfg.HTTPTimeout = 3 * time.Second
	}
	if cfg.ClockSkew < 0 {
		cfg.ClockSkew = 0
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: cfg.HTTPTimeout}
	}
	v := &Verifier{
		ctx:                ctx,
		jwksURL:            cfg.JWKSURL,
		client:             client,
		minRefreshInterval: cfg.MinRefreshInterval,
		clockSkew:          cfg.ClockSkew,
		now:                cfg.Now,
	}
	if v.jwksURL != "" {
		if err := v.fetchAndStore(ctx); err != nil {
			slog.Warn("initial JWKS load failed", "error", err)
		}
		go v.refreshLoop(ctx, cfg.RefreshInterval)
	}
	return v
}

func (v *Verifier) refreshLoop(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := v.fetchAndStore(ctx); err != nil {
				slog.Warn("periodic JWKS refresh failed", "error", err)
			}
		}
	}
}

func (v *Verifier) Verify(ctx context.Context, token string) (Claims, error) {
	hdr, parts, err := parseTokenHeader(token)
	if err != nil {
		return Claims{}, err
	}

	pub, hasKeys := v.lookupKey(hdr.Kid)
	if pub == nil && v.jwksURL != "" {
		_ = v.refreshOnDemand(ctx)
		pub, hasKeys = v.lookupKey(hdr.Kid)
	}
	if !hasKeys {
		return Claims{}, ErrNoKeys
	}
	if pub == nil {
		return Claims{}, ErrUnknownKey
	}
	return verifyWithKey(parts, pub, v.now().UTC(), v.clockSkew)
}

func (v *Verifier) lookupKey(kid string) (*rsa.PublicKey, bool) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	if len(v.keys) == 0 {
		return nil, false
	}
	return v.keys[kid], true
}

func (v *Verifier) refreshOnDemand(ctx context.Context) error {
	_, err, _ := v.group.Do("jwks", func() (any, error) {
		now := v.now()
		v.mu.RLock()
		last := v.lastDemandRefresh
		v.mu.RUnlock()
		if !last.IsZero() && now.Sub(last) < v.minRefreshInterval {
			return nil, nil
		}
		v.mu.Lock()
		v.lastDemandRefresh = now
		v.mu.Unlock()
		return nil, v.fetchAndStore(v.ctx)
	})
	return err
}

func (v *Verifier) fetchAndStore(ctx context.Context) error {
	reqCtx, cancel := context.WithTimeout(ctx, v.client.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, v.jwksURL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := v.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("jwks status %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxJWKSBodyBytes+1))
	if err != nil {
		return err
	}
	if len(body) > maxJWKSBodyBytes {
		return errors.New("jwks response too large")
	}
	keys, err := parseJWKS(body)
	if err != nil {
		return err
	}
	v.mu.Lock()
	v.keys = keys
	v.mu.Unlock()
	return nil
}
