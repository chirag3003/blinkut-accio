package main

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"blinkut/internal/auth"
	"blinkut/internal/telemetry"
	authdb "blinkut/services/gateway/db/generated"

	"github.com/gofiber/fiber/v3"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"
)

const (
	revokedKeyPrefix        = "auth:revoked:"
	revokedCompleteKey      = "auth:revoked:complete"
	revokedRebuildKeyPrefix = "auth:revoked:rebuilding:"
	revocationRebuildBatch  = 500
)

var (
	//go:embed scripts/revocation_check.lua
	revocationCheckSource string
	revocationCheckScript = goredis.NewScript(revocationCheckSource)

	//go:embed scripts/revocation_begin.lua
	revocationBeginSource string
	revocationBeginScript = goredis.NewScript(revocationBeginSource)

	//go:embed scripts/revocation_finalize.lua
	revocationFinalizeSource string
	revocationFinalizeScript = goredis.NewScript(revocationFinalizeSource)

	errSessionRevoked        = errors.New("session revoked")
	errRevocationUnavailable = errors.New("revocation state unavailable")
)

type revocationChecker interface {
	check(ctx context.Context, sid string) error
}

// revocationStore maintains Redis session revocation keys from authoritative
// PostgreSQL rows, guards reads with a completeness marker tied to one Redis
// process, rebuilds after a restart, failover or data loss, and retries failed
// post-commit Redis writes.
type revocationStore struct {
	redis         *goredis.Client
	pool          *pgxpool.Pool
	storeTimeout  time.Duration
	blacklistTTL  time.Duration
	syncInterval  time.Duration
	retryInterval time.Duration

	mu           sync.Mutex
	pendingRetry bool
	failGen      uint64
	lastSyncAt   time.Time
	wakeCh       chan struct{}
}

func newRevocationStore(redis *goredis.Client, pool *pgxpool.Pool, storeTimeout, blacklistTTL, syncInterval, retryInterval time.Duration) *revocationStore {
	return &revocationStore{
		redis:         redis,
		pool:          pool,
		storeTimeout:  storeTimeout,
		blacklistTTL:  blacklistTTL,
		syncInterval:  syncInterval,
		retryInterval: retryInterval,
		wakeCh:        make(chan struct{}, 1),
	}
}

func revokedKey(sid string) string { return revokedKeyPrefix + sid }

// start runs an initial sync/rebuild so cold startups are ready before traffic
// is accepted, then keeps syncing and retrying in the background until the
// returned stop function is called.
func (r *revocationStore) start() func() {
	ctx, cancel := context.WithCancel(context.Background())
	if err := r.syncOnce(ctx); err != nil && !errors.Is(err, context.Canceled) {
		slog.Warn("initial revocation sync failed", "error", err)
		r.markPendingRetry()
	}

	var wg sync.WaitGroup
	wg.Go(func() {
		timer := time.NewTimer(r.nextWait())
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-r.wakeCh:
			case <-timer.C:
			}
			err := r.syncOnce(ctx)
			if err != nil && !errors.Is(err, context.Canceled) {
				slog.Warn("revocation sync failed", "error", err)
				// Back off by retryInterval on errors so immediate connection-refused
				// replies never busy-spin under incoming traffic.
				backoff := time.NewTimer(r.retryInterval)
				select {
				case <-ctx.Done():
					backoff.Stop()
					return
				case <-backoff.C:
				}
				select {
				case <-r.wakeCh:
				default:
				}
			}
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(r.nextWait())
		}
	})
	return func() {
		cancel()
		wg.Wait()
	}
}

func (r *revocationStore) nextWait() time.Duration {
	r.mu.Lock()
	pending := r.pendingRetry
	r.mu.Unlock()
	if pending {
		return r.retryInterval
	}
	return r.syncInterval
}

func (r *revocationStore) noteFailedWrite() {
	r.mu.Lock()
	r.failGen++
	r.pendingRetry = true
	r.mu.Unlock()
	r.wake()
}

func (r *revocationStore) markPendingRetry() {
	r.mu.Lock()
	r.pendingRetry = true
	r.mu.Unlock()
	r.wake()
}

func (r *revocationStore) wake() {
	select {
	case r.wakeCh <- struct{}{}:
	default:
	}
}

// check verifies that sid is not revoked and that the Redis completeness marker
// is present and valid. Missing marker or Redis failure fails closed with
// errRevocationUnavailable and triggers an asynchronous rebuild.
func (r *revocationStore) check(ctx context.Context, sid string) error {
	rctx, cancel := context.WithTimeout(ctx, r.storeTimeout)
	defer cancel()
	res, err := revocationCheckScript.Run(rctx, r.redis, []string{revokedCompleteKey, revokedKey(sid)}).Int()
	if err != nil {
		r.markPendingRetry()
		return fmt.Errorf("%w: %v", errRevocationUnavailable, err)
	}
	switch res {
	case 0:
		return nil
	case 1:
		return errSessionRevoked
	default:
		r.markPendingRetry()
		return errRevocationUnavailable
	}
}

// blacklist pipelines Redis revocation writes for all sids and checks every
// command result. On any error, it schedules background retries from PostgreSQL.
func (r *revocationStore) blacklist(ctx context.Context, sids []uuid.UUID) error {
	if len(sids) == 0 {
		return nil
	}
	rctx, cancel := context.WithTimeout(ctx, r.storeTimeout)
	defer cancel()
	pipe := r.redis.Pipeline()
	cmds := make([]*goredis.StatusCmd, len(sids))
	for i, sid := range sids {
		cmds[i] = pipe.Set(rctx, revokedKey(sid.String()), "1", r.blacklistTTL)
	}
	_, execErr := pipe.Exec(rctx)
	for _, cmd := range cmds {
		if err := cmd.Err(); err != nil {
			r.noteFailedWrite()
			return err
		}
	}
	if execErr != nil {
		r.noteFailedWrite()
		return execErr
	}
	return nil
}

func (r *revocationStore) syncOnce(ctx context.Context) error {
	rctx, cancel := context.WithTimeout(ctx, r.storeTimeout)
	// No session has an empty ID, so only the marker decides.
	state, err := revocationCheckScript.Run(rctx, r.redis, []string{revokedCompleteKey, revokedKey("")}).Int()
	cancel()
	if err != nil {
		r.markPendingRetry()
		return fmt.Errorf("check revocation completeness: %w", err)
	}
	if state != 0 {
		return r.rebuild(ctx)
	}

	r.mu.Lock()
	pending := r.pendingRetry
	failGen := r.failGen
	lastSync := r.lastSyncAt
	r.mu.Unlock()

	now := time.Now().UTC()
	cutoff := now.Add(-r.blacklistTTL)
	if !pending && !lastSync.IsZero() {
		recent := lastSync.Add(-r.storeTimeout)
		if recent.After(cutoff) {
			cutoff = recent
		}
	}

	pctx, pcancel := context.WithTimeout(ctx, r.storeTimeout)
	rows, err := authdb.New(r.pool).ListActiveRevokedSessions(pctx, pgtype.Timestamptz{
		Time:  cutoff,
		Valid: true,
	})
	pcancel()
	if err != nil {
		return fmt.Errorf("list recent revocations: %w", err)
	}
	if err := r.writeRows(ctx, rows, now); err != nil {
		r.markPendingRetry()
		return err
	}

	r.mu.Lock()
	r.lastSyncAt = now
	if r.failGen == failGen {
		r.pendingRetry = false
	}
	r.mu.Unlock()
	return nil
}

func (r *revocationStore) rebuild(ctx context.Context) error {
	r.mu.Lock()
	failGen := r.failGen
	r.mu.Unlock()

	now := time.Now().UTC()
	rebuildKey := revokedRebuildKeyPrefix + uuid.NewString()

	rctx, cancel := context.WithTimeout(ctx, r.storeTimeout)
	err := revocationBeginScript.Run(rctx, r.redis, []string{rebuildKey},
		max(30*time.Second, r.storeTimeout*4).Milliseconds()).Err()
	cancel()
	if err != nil {
		r.markPendingRetry()
		return fmt.Errorf("begin revocation rebuild: %w", err)
	}

	pctx, pcancel := context.WithTimeout(ctx, r.storeTimeout)
	rows, err := authdb.New(r.pool).ListActiveRevokedSessions(pctx, pgtype.Timestamptz{
		Time:  now.Add(-r.blacklistTTL),
		Valid: true,
	})
	pcancel()
	if err != nil {
		r.markPendingRetry()
		return fmt.Errorf("list active revocations: %w", err)
	}

	if err := r.writeRows(ctx, rows, now); err != nil {
		r.markPendingRetry()
		return err
	}

	fctx, fcancel := context.WithTimeout(ctx, r.storeTimeout)
	res, err := revocationFinalizeScript.Run(fctx, r.redis, []string{rebuildKey, revokedCompleteKey}).Int()
	fcancel()
	if err != nil {
		r.markPendingRetry()
		return fmt.Errorf("finalize revocation rebuild: %w", err)
	}
	if res != 1 {
		r.markPendingRetry()
		return errors.New("revocation rebuild interrupted by Redis data loss")
	}

	r.mu.Lock()
	r.lastSyncAt = now
	if r.failGen == failGen {
		r.pendingRetry = false
	}
	r.mu.Unlock()
	slog.Info("revocation state rebuilt", "count", len(rows))
	return nil
}

func (r *revocationStore) writeRows(ctx context.Context, rows []authdb.ListActiveRevokedSessionsRow, now time.Time) error {
	for start := 0; start < len(rows); start += revocationRebuildBatch {
		end := min(start+revocationRebuildBatch, len(rows))
		batch := rows[start:end]

		wctx, cancel := context.WithTimeout(ctx, r.storeTimeout)
		pipe := r.redis.Pipeline()
		var cmds []*goredis.StatusCmd
		for _, row := range batch {
			if !row.RevokedAt.Valid || !row.ID.Valid {
				continue
			}
			rem := row.RevokedAt.Time.UTC().Add(r.blacklistTTL).Sub(now)
			if rem <= 0 {
				continue
			}
			if rem < time.Second {
				rem = time.Second
			}
			sid := uuid.UUID(row.ID.Bytes).String()
			cmds = append(cmds, pipe.Set(wctx, revokedKey(sid), "1", rem))
		}
		if len(cmds) == 0 {
			cancel()
			continue
		}
		_, execErr := pipe.Exec(wctx)
		cancel()
		for _, cmd := range cmds {
			if err := cmd.Err(); err != nil {
				return fmt.Errorf("write revocation entry: %w", err)
			}
		}
		if execErr != nil {
			return fmt.Errorf("write revocations batch: %w", execErr)
		}
	}
	return nil
}

// requireCustomerSession verifies the Bearer JWT locally and checks Redis
// revocation state before admitting any protected Gateway request.
func requireCustomerSession(verifier *auth.Verifier, revocations revocationChecker) fiber.Handler {
	return func(c fiber.Ctx) error {
		header := c.Get("Authorization")
		token, ok := strings.CutPrefix(header, "Bearer ")
		if !ok || token == "" {
			return errorResponse(c, fiber.StatusUnauthorized, "UNAUTHORIZED")
		}
		if verifier == nil || revocations == nil {
			return errorResponse(c, fiber.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
		}
		ctx := c.Context()
		claims, err := verifier.Verify(ctx, token)
		if err != nil {
			if errors.Is(err, auth.ErrNoKeys) {
				return errorResponse(c, fiber.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
			}
			return errorResponse(c, fiber.StatusUnauthorized, "UNAUTHORIZED")
		}
		if err := revocations.check(ctx, claims.Sid); err != nil {
			if errors.Is(err, errSessionRevoked) {
				return errorResponse(c, fiber.StatusUnauthorized, "UNAUTHORIZED")
			}
			telemetry.Logger(ctx).Warn("revocation check unavailable", "error", err)
			return errorResponse(c, fiber.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
		}
		c.SetContext(auth.WithClaims(ctx, claims))
		return c.Next()
	}
}
