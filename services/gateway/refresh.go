package main

import (
	"bytes"
	"context"
	"errors"
	"time"

	"blinkut/internal/telemetry"
	authdb "blinkut/services/gateway/db/generated"

	"github.com/gofiber/fiber/v3"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// originAllowed checks that the request carries a single Origin header matching
// the configured permitted frontend origin.
func (s *signIn) originAllowed(c fiber.Ctx) bool {
	origins := c.GetReqHeaders()["Origin"]
	if len(origins) != 1 {
		return false
	}
	normalized, err := parseOrigin(origins[0])
	if err != nil {
		return false
	}
	return normalized == s.cfg.AllowedOrigin
}

// refresh implements Flow 01 §1.4: validate Origin before accepting the cookie,
// lock the session row, verify status/expiry/revocation, update last_used_at,
// and issue a fresh access JWT for the same session without rotating the cookie
// or extending the session.
func (s *signIn) refresh(c fiber.Ctx) error {
	if !s.originAllowed(c) {
		return errorResponse(c, fiber.StatusForbidden, "FORBIDDEN_ORIGIN")
	}
	if len(bytes.TrimSpace(c.Body())) > 0 {
		return errorResponse(c, fiber.StatusBadRequest, "INVALID_REQUEST")
	}
	rawToken := c.Cookies(refreshCookieName)
	if rawToken == "" {
		clearRefreshCookie(c)
		return errorResponse(c, fiber.StatusUnauthorized, "UNAUTHORIZED")
	}

	ctx := c.Context()
	log := telemetry.Logger(ctx)
	tctx, cancel := context.WithTimeout(ctx, s.cfg.StoreTimeout)
	defer cancel()

	tx, err := s.pool.Begin(tctx)
	if err != nil {
		log.Error("refresh begin failed", "error", err)
		return errorResponse(c, fiber.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
	}
	defer tx.Rollback(tctx)

	q := authdb.New(tx)
	row, err := q.LockSessionByRefreshHash(tctx, refreshTokenDigest(rawToken))
	if errors.Is(err, pgx.ErrNoRows) {
		clearRefreshCookie(c)
		return errorResponse(c, fiber.StatusUnauthorized, "UNAUTHORIZED")
	}
	if err != nil {
		log.Error("refresh lookup failed", "error", err)
		return errorResponse(c, fiber.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
	}

	now := time.Now().UTC()
	expiresAt := row.ExpiresAt.Time.UTC()
	if row.RevokedAt.Valid || !expiresAt.After(now) || expiresAt.Unix() <= now.Unix() {
		clearRefreshCookie(c)
		return errorResponse(c, fiber.StatusUnauthorized, "UNAUTHORIZED")
	}
	if row.UserStatus != "ACTIVE" {
		clearRefreshCookie(c)
		return errorResponse(c, fiber.StatusForbidden, "ACCOUNT_DISABLED")
	}

	if err := q.TouchSession(tctx, authdb.TouchSessionParams{
		Now: pgtype.Timestamptz{Time: now, Valid: true},
		ID:  row.ID,
	}); err != nil {
		log.Error("refresh touch failed", "error", err)
		return errorResponse(c, fiber.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
	}

	access, err := issueAccessToken(s.signer, s.cfg.AccessTTL, row.UserID.Bytes, row.ID.Bytes, now, expiresAt)
	if err != nil {
		log.Error("refresh token signing failed", "error", err)
		return errorResponse(c, fiber.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
	}
	if err := tx.Commit(tctx); err != nil {
		log.Error("refresh commit failed", "error", err)
		return errorResponse(c, fiber.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
	}

	log.Info("session refreshed", "user_id", row.UserID.String(), "session_id", row.ID.String())
	c.Set("Cache-Control", "no-store")
	return c.JSON(access)
}
