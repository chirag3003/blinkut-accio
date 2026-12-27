package dlq

import (
	"context"
	"errors"

	"blinkut/internal/telemetry"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Key describes the owning source's primary key, which is not necessarily
// the event ID in the payload (and for webhook receipts need not be a UUID).
type Key int

const (
	ID Key = iota
	EventUUID
	EventText
)

// ConsumerHandler applies the owning consumer's normal effect to the raw bytes.
// A rejection leaves the row quarantined; an error rolls back the transaction.
type ConsumerHandler func(context.Context, pgx.Tx, []byte) (rejection string, err error)

type Source struct {
	table        string
	key          Key
	column       string
	cast         string
	eventType    string
	deadStatus   string
	readyStatus  string
	eligibility  string
	consumerName string
	handler      ConsumerHandler
}

func Outbox(schema string) Source {
	return Job(pgx.Identifier{schema, "outbox_events"}, EventUUID, "event_type", "PENDING", "")
}

// Job reschedules an existing row for the normal worker. eligibility is a
// static SQL predicate supplied by the owner, never by the CLI.
func Job(table pgx.Identifier, key Key, eventType, ready, eligibility string) Source {
	column, cast := "event_id", "::text::uuid"
	if key == ID {
		column = "id"
	} else if key == EventText {
		cast = "::text"
	}
	if eligibility != "" {
		eligibility = " AND (" + eligibility + ")"
	}
	return Source{
		table: table.Sanitize(), key: key, column: column, cast: cast,
		eventType:  pgx.Identifier{eventType}.Sanitize(),
		deadStatus: "DEAD_LETTER", readyStatus: ready, eligibility: eligibility,
	}
}

func Consumer(schema, name, deadStatus string, handle ConsumerHandler) Source {
	return Source{
		table: pgx.Identifier{schema, "dead_letter_events"}.Sanitize(),
		key:   ID, column: "id", cast: "::text::uuid", eventType: "event_type", deadStatus: deadStatus,
		consumerName: name, handler: handle,
	}
}

type listedRow struct {
	id      string
	summary []byte
}

func (s Source) page(ctx context.Context, pool *pgxpool.Pool, after *string, limit int) ([]listedRow, error) {
	rows, err := pool.Query(ctx, `SELECT `+s.column+`::text,
		jsonb_build_object('id', `+s.column+`, 'event_id', event_id, 'event_type', `+s.eventType+`, 'status', status)
		FROM `+s.table+` WHERE status = $1 AND ($2`+s.cast+` IS NULL OR `+s.column+` > $2`+s.cast+`)
		ORDER BY `+s.column+` LIMIT $3`, s.deadStatus, after, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (listedRow, error) {
		var r listedRow
		err := row.Scan(&r.id, &r.summary)
		return r, err
	})
}

func (s Source) inspect(ctx context.Context, pool *pgxpool.Pool, id string) ([]byte, error) {
	var row []byte
	err := pool.QueryRow(ctx, `SELECT to_jsonb(d) || jsonb_build_object('id', `+s.column+`)
		FROM `+s.table+` AS d WHERE `+s.column+` = $1`+s.cast+`
		AND (status = $2 OR replay_history <> '[]'::jsonb)`, id, s.deadStatus).Scan(&row)
	return row, err
}

func (s Source) remaining(ctx context.Context, pool *pgxpool.Pool) (int64, error) {
	var count int64
	err := pool.QueryRow(ctx, `SELECT count(*) FROM `+s.table+` WHERE status = $1`, s.deadStatus).Scan(&count)
	return count, err
}

// restore gives ctx the correlation and business IDs that a failed record was
// saved with.
func restore(ctx context.Context, records ...[]byte) context.Context {
	correlationID, ids := telemetry.RecordIDs(records...)
	return telemetry.With(telemetry.WithCorrelationID(ctx, correlationID), ids...)
}

// Each replay claims one row. The owner effect and its acknowledgement share
// the transaction, so a crash releases the claim and rolls back both. The
// claimed records are returned even with an error, for their IDs.
func (s Source) replay(ctx context.Context, pool *pgxpool.Pool, id string) (outcome string, records [][]byte, err error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return "", nil, err
	}
	defer tx.Rollback(context.Background())
	var row []byte
	err = tx.QueryRow(ctx, `SELECT to_jsonb(d) FROM `+s.table+` AS d WHERE `+s.column+` = $1`+s.cast+
		` AND status = $2 FOR UPDATE SKIP LOCKED`, id, s.deadStatus).Scan(&row)
	if errors.Is(err, pgx.ErrNoRows) {
		return "not_claimed", nil, nil
	}
	if err != nil {
		return "", nil, err
	}
	records = [][]byte{row}
	if s.handler != nil {
		var raw []byte
		outcome, raw, err = s.replayConsumer(ctx, tx, id, row)
		records = append(records, raw)
	} else {
		outcome, err = s.reschedule(ctx, tx, id)
	}
	if err != nil {
		return "", records, err
	}
	return outcome, records, tx.Commit(ctx)
}

func (s Source) replayConsumer(ctx context.Context, tx pgx.Tx, id string, row []byte) (string, []byte, error) {
	var consumer string
	var raw []byte
	if err := tx.QueryRow(ctx, `SELECT consumer_name, raw_payload FROM `+s.table+
		` WHERE id = $1::text::uuid`, id).Scan(&consumer, &raw); err != nil {
		return "", nil, err
	}
	rejection := "unrecognized consumer"
	if consumer == s.consumerName {
		var err error
		rejection, err = s.handler(restore(ctx, row, raw), tx, raw)
		if err != nil {
			return "", raw, err
		}
	}
	outcome, status := "replayed", "REPLAYED"
	if rejection != "" {
		outcome, status = "rejected", s.deadStatus
	}
	_, err := tx.Exec(ctx, `UPDATE `+s.table+` SET status = $2, retry_count = retry_count + 1,
		replayed_at = CASE WHEN $2 = 'REPLAYED' THEN clock_timestamp() ELSE replayed_at END,
		replay_history = replay_history || jsonb_build_array(jsonb_build_object(
			'at', clock_timestamp(), 'outcome', $3::text, 'reason', NULLIF($4::text, '')))
		WHERE id = $1::text::uuid`, id, status, outcome, rejection)
	return outcome, raw, err
}

func (s Source) reschedule(ctx context.Context, tx pgx.Tx, id string) (string, error) {
	tag, err := tx.Exec(ctx, `UPDATE `+s.table+` SET status = $2, attempt_count = 0,
		next_retry_at = clock_timestamp(), lease_owner = NULL, lease_expires_at = NULL, last_error = NULL,
		replay_history = replay_history || jsonb_build_array(jsonb_build_object(
			'at', clock_timestamp(), 'outcome', 'rescheduled', 'attempt_count', attempt_count, 'last_error', last_error))
		WHERE `+s.column+` = $1`+s.cast+s.eligibility, id, s.readyStatus)
	if err != nil {
		return "", err
	}
	if tag.RowsAffected() == 0 {
		return "ineligible", nil
	}
	return "rescheduled", nil
}
