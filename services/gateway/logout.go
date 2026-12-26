package main

import (
	"context"
	"errors"
	"time"

	"blinkut/internal/auth"
	"blinkut/internal/telemetry"
	authdb "blinkut/services/gateway/db/generated"

	"github.com/gofiber/fiber/v3"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// logout implements Flow 01 §1.7 for the current authenticated session.
func (s *signIn) logout(c fiber.Ctx) error {
	ctx := c.Context()
	log := telemetry.Logger(ctx)
	claims, ok := auth.ClaimsFromContext(ctx)
	if !ok {
		return errorResponse(c, fiber.StatusUnauthorized, "UNAUTHORIZED")
	}
	userID, err := uuid.Parse(claims.Sub)
	if err != nil {
		return errorResponse(c, fiber.StatusUnauthorized, "UNAUTHORIZED")
	}
	sessionID, err := uuid.Parse(claims.Sid)
	if err != nil {
		return errorResponse(c, fiber.StatusUnauthorized, "UNAUTHORIZED")
	}

	tctx, cancel := context.WithTimeout(ctx, s.cfg.StoreTimeout)
	defer cancel()

	tx, err := s.pool.Begin(tctx)
	if err != nil {
		log.Error("logout begin failed", "error", err)
		return errorResponse(c, fiber.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
	}
	defer tx.Rollback(tctx)

	q := authdb.New(tx)
	row, err := q.LockSessionForLogout(tctx, authdb.LockSessionForLogoutParams{
		ID:     pgtype.UUID{Bytes: sessionID, Valid: true},
		UserID: pgtype.UUID{Bytes: userID, Valid: true},
	})
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		log.Error("logout lock session failed", "error", err)
		return errorResponse(c, fiber.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
	}
	if err == nil && !row.RevokedAt.Valid {
		// A refresh that held the session has issued its token by now, so the
		// blacklist entry outlives that token.
		if err := q.RevokeSession(tctx, authdb.RevokeSessionParams{
			Now:    pgtype.Timestamptz{Time: time.Now().UTC(), Valid: true},
			ID:     pgtype.UUID{Bytes: sessionID, Valid: true},
			UserID: pgtype.UUID{Bytes: userID, Valid: true},
		}); err != nil {
			log.Error("logout revoke session failed", "error", err)
			return errorResponse(c, fiber.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
		}
	}
	if err := tx.Commit(tctx); err != nil {
		log.Error("logout commit failed", "error", err)
		return errorResponse(c, fiber.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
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
	claims, ok := auth.ClaimsFromContext(ctx)
	if !ok {
		return errorResponse(c, fiber.StatusUnauthorized, "UNAUTHORIZED")
	}
	userID, err := uuid.Parse(claims.Sub)
	if err != nil {
		return errorResponse(c, fiber.StatusUnauthorized, "UNAUTHORIZED")
	}
	sessionID, err := uuid.Parse(claims.Sid)
	if err != nil {
		return errorResponse(c, fiber.StatusUnauthorized, "UNAUTHORIZED")
	}

	now := time.Now().UTC()
	tctx, cancel := context.WithTimeout(ctx, s.cfg.StoreTimeout)
	defer cancel()

	tx, err := s.pool.Begin(tctx)
	if err != nil {
		log.Error("logout-all begin failed", "error", err)
		return errorResponse(c, fiber.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
	}
	defer tx.Rollback(tctx)

	q := authdb.New(tx)
	pgUID := pgtype.UUID{Bytes: userID, Valid: true}
	pgSID := pgtype.UUID{Bytes: sessionID, Valid: true}

	if _, err := q.LockCustomerByID(tctx, pgUID); err != nil && !errors.Is(err, pgx.ErrNoRows) {
		log.Error("logout-all lock customer failed", "error", err)
		return errorResponse(c, fiber.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
	}

	ids, err := q.LockUserSessionsForLogoutAll(tctx, authdb.LockUserSessionsForLogoutAllParams{
		UserID:           pgUID,
		Now:              pgtype.Timestamptz{Time: now, Valid: true},
		CurrentSessionID: pgSID,
		RevokedCutoff:    pgtype.Timestamptz{Time: now.Add(-s.revocations.blacklistTTL), Valid: true},
	})
	if err != nil {
		log.Error("logout-all lock sessions failed", "error", err)
		return errorResponse(c, fiber.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
	}

	if len(ids) > 0 {
		if err := q.RevokeSessionsByIDs(tctx, authdb.RevokeSessionsByIDsParams{
			Now: pgtype.Timestamptz{Time: time.Now().UTC(), Valid: true}, // As in logout, after the lock.
			Ids: ids,
		}); err != nil {
			log.Error("logout-all revoke sessions failed", "error", err)
			return errorResponse(c, fiber.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
		}
	}

	if err := tx.Commit(tctx); err != nil {
		log.Error("logout-all commit failed", "error", err)
		return errorResponse(c, fiber.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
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
