package main

import (
	"context"
	"errors"
	"time"

	"blinkut/internal/auth"
	"blinkut/internal/postgres"
	"blinkut/internal/telemetry"
	authdb "blinkut/services/gateway/db/generated"

	"github.com/gofiber/fiber/v3"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// logout implements Flow 01 §1.7 for the current authenticated session.
func (s *signIn) logout(c fiber.Ctx) error {
	ctx := c.Context()
	log := telemetry.Logger(ctx)
	userID, sessionID := auth.CustomerFromContext(ctx)

	tctx, cancel := context.WithTimeout(ctx, s.cfg.StoreTimeout)
	defer cancel()

	tx, err := s.pool.Begin(tctx)
	if err != nil {
		return unavailable(c, "logout begin failed", err)
	}
	defer tx.Rollback(tctx)

	q := authdb.New(tx)
	row, err := q.LockSessionForLogout(tctx, authdb.LockSessionForLogoutParams{
		ID:     postgres.UUID(sessionID),
		UserID: postgres.UUID(userID),
	})
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return unavailable(c, "logout lock session failed", err)
	}
	if err == nil && !row.RevokedAt.Valid {
		// A refresh that held the session has issued its token by now, so the
		// blacklist entry outlives that token.
		if err := q.RevokeSession(tctx, authdb.RevokeSessionParams{
			Now:    postgres.Timestamptz(time.Now().UTC()),
			ID:     postgres.UUID(sessionID),
			UserID: postgres.UUID(userID),
		}); err != nil {
			return unavailable(c, "logout revoke session failed", err)
		}
	}
	if err := tx.Commit(tctx); err != nil {
		return unavailable(c, "logout commit failed", err)
	}

	if err := s.revocations.blacklist(ctx, []uuid.UUID{sessionID}); err != nil {
		log.Error("logout redis blacklist failed", "user_id", userID.String(), "session_id", sessionID.String(), "error", err)
		return errorResponse(c, fiber.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
	}

	log.Info("session logged out", "user_id", userID.String(), "session_id", sessionID.String())
	clearRefreshCookie(c)
	c.Set("Cache-Control", "no-store")
	return c.SendStatus(fiber.StatusNoContent)
}

// logoutAll implements Flow 01 §1.7 for every unexpired session of the
// authenticated Customer, serializing on the user row with concurrent sign-ins.
func (s *signIn) logoutAll(c fiber.Ctx) error {
	ctx := c.Context()
	log := telemetry.Logger(ctx)
	userID, sessionID := auth.CustomerFromContext(ctx)

	now := time.Now().UTC()
	tctx, cancel := context.WithTimeout(ctx, s.cfg.StoreTimeout)
	defer cancel()

	tx, err := s.pool.Begin(tctx)
	if err != nil {
		return unavailable(c, "logout-all begin failed", err)
	}
	defer tx.Rollback(tctx)

	q := authdb.New(tx)
	pgUID := postgres.UUID(userID)
	pgSID := postgres.UUID(sessionID)

	if _, err := q.LockCustomerByID(tctx, pgUID); err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return unavailable(c, "logout-all lock customer failed", err)
	}

	ids, err := q.LockUserSessionsForLogoutAll(tctx, authdb.LockUserSessionsForLogoutAllParams{
		UserID:           pgUID,
		Now:              postgres.Timestamptz(now),
		CurrentSessionID: pgSID,
		RevokedCutoff:    postgres.Timestamptz(now.Add(-s.revocations.blacklistTTL)),
	})
	if err != nil {
		return unavailable(c, "logout-all lock sessions failed", err)
	}

	if len(ids) > 0 {
		if err := q.RevokeSessionsByIDs(tctx, authdb.RevokeSessionsByIDsParams{
			Now: postgres.Timestamptz(time.Now().UTC()), // As in logout, after the lock.
			Ids: ids,
		}); err != nil {
			return unavailable(c, "logout-all revoke sessions failed", err)
		}
	}

	if err := tx.Commit(tctx); err != nil {
		return unavailable(c, "logout-all commit failed", err)
	}

	sids := make([]uuid.UUID, 0, len(ids)+1)
	hasCurrent := false
	for _, id := range ids {
		if !id.Valid {
			continue
		}
		u := uuid.UUID(id.Bytes)
		if u == sessionID {
			hasCurrent = true
		}
		sids = append(sids, u)
	}
	if !hasCurrent {
		sids = append(sids, sessionID)
	}

	if err := s.revocations.blacklist(ctx, sids); err != nil {
		log.Error("logout-all redis blacklist failed", "user_id", userID.String(), "session_count", len(sids), "error", err)
		return errorResponse(c, fiber.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
	}

	log.Info("all sessions logged out", "user_id", userID.String(), "session_count", len(sids))
	clearRefreshCookie(c)
	c.Set("Cache-Control", "no-store")
	return c.SendStatus(fiber.StatusNoContent)
}
