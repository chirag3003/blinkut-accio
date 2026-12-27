package projector

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// commit applies the batch's effects with the dead letters and the
// checkpoint on the lock-owning connection. A caller may acknowledge the
// batch only after this returns nil.
func (r *Runner) commit(ctx context.Context, conn *pgx.Conn, b Batch, letters []deadLetter, end int64) error {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := b.Apply(ctx, tx); err != nil {
		return err
	}
	for _, l := range letters {
		if err := r.quarantine(ctx, tx, l); err != nil {
			return err
		}
	}
	if err := r.advanceCheckpoint(ctx, tx, end); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// loadCheckpoint returns the last fully handled offset, or -1 before the
// first batch.
func (r *Runner) loadCheckpoint(ctx context.Context, conn *pgx.Conn) (int64, error) {
	var offset int64
	err := conn.QueryRow(ctx, `SELECT last_processed_offset FROM `+r.checkpoints+`
		WHERE consumer_name = $1 AND stream_name = $2`, r.consumerName, r.stream).Scan(&offset)
	if errors.Is(err, pgx.ErrNoRows) {
		return -1, nil
	}
	return offset, err
}

// advanceCheckpoint moves progress forward and never backwards, whatever
// arrives out of order after a failover.
func (r *Runner) advanceCheckpoint(ctx context.Context, tx pgx.Tx, end int64) error {
	_, err := tx.Exec(ctx, `INSERT INTO `+r.checkpoints+` AS c
		(consumer_name, stream_name, last_processed_offset)
		VALUES ($1, $2, $3)
		ON CONFLICT (consumer_name, stream_name) DO UPDATE
		SET last_processed_offset = EXCLUDED.last_processed_offset,
		    updated_at = now()
		WHERE c.last_processed_offset < EXCLUDED.last_processed_offset`,
		r.consumerName, r.stream, end)
	return err
}

// dropCheckpoint makes the next subscription start at the first event.
func (r *Runner) dropCheckpoint(ctx context.Context, conn *pgx.Conn) error {
	ctx, cancel := context.WithTimeout(ctx, r.settings.DBTimeout)
	defer cancel()
	_, err := conn.Exec(ctx, `DELETE FROM `+r.checkpoints+`
		WHERE consumer_name = $1 AND stream_name = $2`, r.consumerName, r.stream)
	return err
}

// quarantine stores one undeliverable payload with whatever metadata can
// still be decoded from it. The raw bytes stay authoritative even when no
// metadata can be recovered. An offset already on record is the same event
// and keeps its record, unless a rebuild resolved that one. A stream that was
// lost and declared again holds another event there.
func (r *Runner) quarantine(ctx context.Context, tx pgx.Tx, l deadLetter) error {
	id := uuid.New()
	var metadata struct {
		EventID   string `json:"event_id"`
		EventType string `json:"event_type"`
	}
	_ = json.Unmarshal(l.body, &metadata)
	eventID, parseErr := uuid.Parse(metadata.EventID)
	_, err := tx.Exec(ctx, `INSERT INTO `+r.deadLetters+` AS d (
		id, consumer_name, stream_name, stream_offset, event_id, event_type, raw_payload, error_reason)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (consumer_name, stream_name, stream_offset) DO UPDATE
		SET event_id = EXCLUDED.event_id, event_type = EXCLUDED.event_type, raw_payload = EXCLUDED.raw_payload,
		    error_reason = EXCLUDED.error_reason, status = DEFAULT
		WHERE d.status = 'RESOLVED' OR d.raw_payload <> EXCLUDED.raw_payload`,
		id, r.consumerName, r.stream, l.offset,
		pgtype.UUID{Bytes: eventID, Valid: parseErr == nil},
		pgtype.Text{String: metadata.EventType,
			Valid: metadata.EventType != "" && !strings.ContainsRune(metadata.EventType, 0)},
		append([]byte{}, l.body...), l.reason)
	if err != nil {
		return err
	}
	slog.Warn("stream event quarantined", "stream", r.stream, "consumer", r.consumerName,
		"event_id", metadata.EventID, "dead_letter_id", id.String(), "stream_offset", l.offset, "reason", l.reason)
	return nil
}
