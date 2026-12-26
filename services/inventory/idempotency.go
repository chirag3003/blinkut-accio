package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"blinkut/internal/postgres"
	inventorydb "blinkut/services/inventory/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// idempotentRequest is one use of a customer's Idempotency-Key. Without a key
// every method does nothing.
type idempotentRequest struct {
	userID         uuid.UUID
	operation, key string
	fingerprint    [sha256.Size]byte
}

func newIdempotentRequest(userID uuid.UUID, operation, key string, payload any) (idempotentRequest, error) {
	raw, err := json.Marshal(payload)
	return idempotentRequest{userID: userID, operation: operation, key: key, fingerprint: sha256.Sum256(raw)}, err
}

// lock serializes competing uses of the key until the transaction ends.
func (r idempotentRequest) lock(ctx context.Context, q *inventorydb.Queries) error {
	if r.key == "" {
		return nil
	}
	return q.LockIdempotencyKey(ctx, inventorydb.LockIdempotencyKeyParams{UserID: postgres.UUID(r.userID), Operation: r.operation, Key: r.key})
}

// replay loads the original response into out if the key is retained.
func (r idempotentRequest) replay(ctx context.Context, q *inventorydb.Queries, out any) (bool, error) {
	if r.key == "" {
		return false, nil
	}
	row, err := q.GetIdempotencyKey(ctx, inventorydb.GetIdempotencyKeyParams{UserID: postgres.UUID(r.userID), Operation: r.operation, Key: r.key})
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !bytes.Equal(row.Fingerprint, r.fingerprint[:]) {
		return false, errIdempotencyConflict
	}
	return true, json.Unmarshal(row.Response, out)
}

// save retains a successful response. Call it in the transaction holding lock.
func (r idempotentRequest) save(ctx context.Context, q *inventorydb.Queries, response any, ttl time.Duration) error {
	if r.key == "" {
		return nil
	}
	raw, err := json.Marshal(response)
	if err != nil {
		return err
	}
	return q.SaveIdempotencyKey(ctx, inventorydb.SaveIdempotencyKeyParams{
		UserID: postgres.UUID(r.userID), Operation: r.operation, Key: r.key,
		Fingerprint: r.fingerprint[:], Response: raw, TtlSeconds: ttl.Seconds(),
	})
}

// deleteExpiredKeys runs until ctx is done. Expired keys are already ignored,
// so this only bounds the table.
func deleteExpiredKeys(ctx context.Context, pool *pgxpool.Pool, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if _, err := inventorydb.New(pool).DeleteExpiredIdempotencyKeys(ctx); err != nil && ctx.Err() == nil {
			slog.Warn("idempotency key cleanup failed", "error", err)
		}
	}
}
