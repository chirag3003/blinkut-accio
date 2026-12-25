-- name: ClaimHeartbeat :one
-- Takes the next version if the interval has passed. A replica that waited for
-- the row lock sees the winner's time and gets no row.
UPDATE inventory.heartbeat
SET version = version + 1, emitted_at = now()
WHERE emitted_at <= now() - make_interval(secs => sqlc.arg(interval_seconds)::float8)
RETURNING version, emitted_at;

-- name: OldestUnpublishedStock :many
-- The stock keys waiting longest, with the version each has reached.
SELECT aggregate_id,
    max(aggregate_version)::bigint AS required_version,
    extract(epoch FROM now() - min(created_at))::float8 AS age_seconds
FROM inventory.outbox_events
WHERE status <> 'PUBLISHED' AND aggregate_type = 'stock'
GROUP BY aggregate_id
ORDER BY min(created_at)
LIMIT sqlc.arg(max_keys)::int;

-- name: DropRejectedHeartbeats :exec
-- A newer beat replaces one the broker refused, which would otherwise hold back
-- every later version.
DELETE FROM inventory.outbox_events
WHERE aggregate_id = '"inventory"' AND aggregate_type = 'heartbeat' AND status IN ('FAILED', 'DEAD_LETTER');
