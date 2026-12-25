package main

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"time"

	authdb "blinkut/services/gateway/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

var errAccountDisabled = errors.New("account disabled")

const maxUserAgentLen = 512

type customerSession struct {
	UserID       uuid.UUID
	SessionID    uuid.UUID
	Name         *string
	IsNewUser    bool
	RefreshToken string // returned to the client only; PostgreSQL keeps its digest
	CreatedAt    time.Time
	ExpiresAt    time.Time // absolute; never extended
}

// createSession finds or creates the Customer for a verified phone and adds a
// device session in one transaction. The user row stays locked until commit,
// which serializes sign-ins with logout-all for the same Customer. A returning
// Customer's profile is never changed.
func (s *signIn) createSession(ctx context.Context, phone, userAgent, ip string) (customerSession, error) {
	ctx, cancel := context.WithTimeout(ctx, s.cfg.StoreTimeout)
	defer cancel()
	refreshToken, refreshDigest, err := newRefreshToken()
	if err != nil {
		return customerSession{}, err
	}
	now := time.Now().UTC()
	sess := customerSession{
		SessionID:    uuid.New(),
		RefreshToken: refreshToken,
		CreatedAt:    now,
		ExpiresAt:    now.Add(s.cfg.RefreshTTL),
	}
	nowTS := pgtype.Timestamptz{Time: now, Valid: true}
	phoneText := pgtype.Text{String: phone, Valid: true}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return customerSession{}, err
	}
	defer tx.Rollback(ctx)
	q := authdb.New(tx)

	var (
		userID pgtype.UUID
		name   pgtype.Text
		status string
	)
	inserted, err := q.InsertCustomer(ctx, authdb.InsertCustomerParams{
		ID: pgtype.UUID{Bytes: uuid.New(), Valid: true}, Phone: phoneText, Now: nowTS,
	})
	switch {
	case err == nil:
		userID, name, status, sess.IsNewUser = inserted.ID, inserted.Name, inserted.Status, true
	case errors.Is(err, pgx.ErrNoRows):
		// The phone already has an account, possibly committed concurrently.
		existing, err := q.LockCustomerByPhone(ctx, phoneText)
		if err != nil {
			return customerSession{}, fmt.Errorf("lock customer: %w", err)
		}
		userID, name, status = existing.ID, existing.Name, existing.Status
	default:
		return customerSession{}, fmt.Errorf("insert customer: %w", err)
	}
	if status != "ACTIVE" {
		return customerSession{}, errAccountDisabled
	}
	if !sess.IsNewUser {
		if err := q.RecordCustomerLogin(ctx, authdb.RecordCustomerLoginParams{Now: nowTS, ID: userID}); err != nil {
			return customerSession{}, fmt.Errorf("record login: %w", err)
		}
	}

	params := authdb.InsertSessionParams{
		ID:               pgtype.UUID{Bytes: sess.SessionID, Valid: true},
		UserID:           userID,
		RefreshTokenHash: refreshDigest,
		CreatedAt:        nowTS,
		ExpiresAt:        pgtype.Timestamptz{Time: sess.ExpiresAt, Valid: true},
	}
	if userAgent != "" {
		params.UserAgent = pgtype.Text{String: truncateUTF8(userAgent, maxUserAgentLen), Valid: true}
	}
	if addr, err := netip.ParseAddr(ip); err == nil {
		params.IpAddress = &addr
	}
	if err := q.InsertSession(ctx, params); err != nil {
		return customerSession{}, fmt.Errorf("insert session: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return customerSession{}, fmt.Errorf("commit session: %w", err)
	}
	sess.UserID = userID.Bytes
	if name.Valid {
		sess.Name = &name.String
	}
	return sess, nil
}

func truncateUTF8(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && s[n]&0xC0 == 0x80 {
		n--
	}
	return s[:n]
}
