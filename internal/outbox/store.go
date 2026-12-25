package outbox

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// store runs every statement on the session holding the leader lock, so a relay
// that lost the lock can no longer claim events or record results.
type store struct {
	conn        *pgx.Conn
	table       string
	settings    settings
	cursor      aggregate
	nextCleanup time.Time
}

type aggregate struct {
	kind string
	id   []byte
}

// storeError means the session is lost or unusable and leadership must end.
type storeError struct{ err error }

func (e *storeError) Error() string { return "outbox: " + e.err.Error() }
func (e *storeError) Unwrap() error { return e.err }

func storeFailure(err error) error {
	if err == nil {
		return nil
	}
	return &storeError{err}
}

func (s *store) close() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	s.conn.Close(ctx)
}

func (s *store) tryLock(ctx context.Context, name string) (locked bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, s.settings.lease)
	defer cancel()
	err = s.conn.QueryRow(ctx, `SELECT pg_try_advisory_lock(hashtextextended($1, 0))`, name).Scan(&locked)
	return locked, storeFailure(err)
}

// stillLeading asks PostgreSQL, because a relay that was paused can hold a claim
// from a session that has ended since.
func (s *store) stillLeading(ctx context.Context) error {
	return storeFailure(s.conn.Ping(ctx))
}

type row struct {
	EventID       uuid.UUID
	EventType     string
	RoutingKey    string
	Payload       []byte
	CorrelationID string
	Agrees        bool // The envelope agrees with the row.
}

// claim leases the earliest unpublished version of up to batchSize aggregates.
// It walks from one aggregate to the next through the unpublished index, so a
// long backlog on one aggregate costs one step. Only the earliest version is
// looked at: if it is leased, waiting or dead-lettered, the aggregate is
// blocked. Each batch continues after the previous one to be fair.
func (s *store) claim(ctx context.Context, claim uuid.UUID) ([]row, error) {
	for {
		start := s.cursor
		rows, err := s.claimAfterCursor(ctx, claim)
		if err != nil {
			return nil, storeFailure(err)
		}
		if len(rows) < s.settings.batchSize {
			s.cursor = aggregate{}
		}
		if len(rows) > 0 || start.kind == "" {
			return rows, nil
		}
	}
}

func (s *store) claimAfterCursor(ctx context.Context, claim uuid.UUID) ([]row, error) {
	after := s.cursor
	if after.id == nil {
		after.id = []byte("null") // Sorts before the strings and objects used as IDs.
	}
	const columns = `event_id, aggregate_type, aggregate_id, status, next_retry_at, lease_expires_at`
	result, err := s.conn.Query(ctx, `
		WITH RECURSIVE heads AS (
			(SELECT 1 AS n, `+columns+` FROM `+s.table+`
			 WHERE status <> 'PUBLISHED' AND (aggregate_id, aggregate_type) > ($2::jsonb, $3::text)
			 ORDER BY aggregate_id, aggregate_type, aggregate_version LIMIT 1)
			UNION ALL
			SELECT previous.n + 1, head.* FROM heads previous CROSS JOIN LATERAL (
				SELECT `+columns+` FROM `+s.table+`
				WHERE status <> 'PUBLISHED'
				  AND (aggregate_id, aggregate_type) > (previous.aggregate_id, previous.aggregate_type)
				ORDER BY aggregate_id, aggregate_type, aggregate_version LIMIT 1) head
		), due AS (
			SELECT n, event_id FROM heads
			WHERE (status IN ('PENDING', 'FAILED') AND next_retry_at <= clock_timestamp())
			   OR (status = 'PUBLISHING' AND lease_expires_at <= clock_timestamp())
			LIMIT $4
		)
		UPDATE `+s.table+` o
		SET status = 'PUBLISHING', lease_owner = $1,
		    lease_expires_at = clock_timestamp() + make_interval(secs => $5)
		FROM due WHERE o.event_id = due.event_id
		RETURNING due.n, o.aggregate_type, o.aggregate_id, o.event_id, o.event_type, o.routing_key, o.payload,
			COALESCE(o.payload->>'correlation_id', ''),
			COALESCE(o.payload->>'event_id' = o.event_id::text
				AND o.payload->>'event_type' = o.event_type
				AND o.payload->>'aggregate_type' = o.aggregate_type
				AND o.payload->'aggregate_id' = o.aggregate_id
				AND o.payload->'aggregate_version' = to_jsonb(o.aggregate_version), false)`,
		claim, after.id, after.kind, s.settings.batchSize, s.settings.lease.Seconds())
	if err != nil {
		return nil, err
	}
	var last int
	return pgx.CollectRows(result, func(r pgx.CollectableRow) (row, error) {
		var out row
		var n int
		var key aggregate
		err := r.Scan(&n, &key.kind, &key.id, &out.EventID, &out.EventType, &out.RoutingKey, &out.Payload,
			&out.CorrelationID, &out.Agrees)
		if n > last {
			last, s.cursor = n, key
		}
		return out, err
	})
}

// The updates below apply only to rows still held under this claim.

func (s *store) markPublished(ctx context.Context, claim uuid.UUID, ids []uuid.UUID) error {
	if len(ids) == 0 {
		return nil
	}
	_, err := s.conn.Exec(ctx, `
		UPDATE `+s.table+`
		SET status = 'PUBLISHED', published_at = clock_timestamp(), last_error = NULL,
		    lease_owner = NULL, lease_expires_at = NULL
		WHERE event_id = ANY($1) AND lease_owner = $2 AND status = 'PUBLISHING'`, ids, claim)
	return storeFailure(err)
}

// release makes events due again without spending an attempt.
func (s *store) release(ctx context.Context, claim uuid.UUID, ids []uuid.UUID, reason string) error {
	if len(ids) == 0 {
		return nil
	}
	_, err := s.conn.Exec(ctx, `
		UPDATE `+s.table+`
		SET status = 'PENDING', last_error = $3, lease_owner = NULL, lease_expires_at = NULL
		WHERE event_id = ANY($1) AND lease_owner = $2 AND status = 'PUBLISHING'`, ids, claim, reason)
	return storeFailure(err)
}

type failure struct {
	EventID   uuid.UUID
	EventType string
	Status    string
	Attempts  int
}

// reject spends one attempt. The event is retried with backoff, or becomes a
// dead letter if it is permanently invalid or this was its last attempt.
func (s *store) reject(ctx context.Context, claim uuid.UUID, ids []uuid.UUID, reason string, permanent bool) ([]failure, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	result, err := s.conn.Query(ctx, `
		UPDATE `+s.table+`
		SET attempt_count = attempt_count + 1,
		    status = CASE WHEN $4 OR attempt_count + 1 >= $5 THEN 'DEAD_LETTER' ELSE 'FAILED' END,
		    next_retry_at = clock_timestamp() + make_interval(secs =>
		        least($7::float8, $6::float8 * 2 ^ least(attempt_count, 30)) * (0.5 + random() / 2)),
		    last_error = $3, lease_owner = NULL, lease_expires_at = NULL
		WHERE event_id = ANY($1) AND lease_owner = $2 AND status = 'PUBLISHING'
		RETURNING event_id, event_type, status, attempt_count`,
		ids, claim, reason, permanent, s.settings.maxAttempts, s.settings.retryMin.Seconds(), s.settings.retryMax.Seconds())
	if err != nil {
		return nil, storeFailure(err)
	}
	failures, err := pgx.CollectRows(result, pgx.RowToStructByPos[failure])
	return failures, storeFailure(err)
}

// cleanUpIfDue deletes one batch of old published rows. A full batch leaves the
// next one due at once, so publishing continues in between.
func (s *store) cleanUpIfDue(ctx context.Context) error {
	if ctx.Err() != nil || time.Now().Before(s.nextCleanup) {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.settings.lease)
	defer cancel()
	deleted, err := s.conn.Exec(ctx, fmt.Sprintf(`
		DELETE FROM %[1]s WHERE event_id IN (
			SELECT event_id FROM %[1]s
			WHERE status = 'PUBLISHED' AND published_at < now() - make_interval(secs => $1)
			ORDER BY published_at LIMIT $2)`, s.table), s.settings.retention.Seconds(), s.settings.cleanupBatch)
	if err != nil {
		return storeFailure(err)
	}
	if deleted.RowsAffected() < int64(s.settings.cleanupBatch) {
		s.nextCleanup = time.Now().Add(s.settings.cleanupInterval)
	}
	return nil
}
