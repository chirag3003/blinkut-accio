-- name: AdvanceStockHeartbeat :one
-- No row means an old or replayed beat. A stale one never moves the time back
-- and never clears an unbounded report.
INSERT INTO catalog.stock_heartbeat AS h (version, occurred_at, unbounded)
VALUES (sqlc.arg(version), sqlc.arg(occurred_at), sqlc.arg(unbounded))
ON CONFLICT (only_row) DO UPDATE
SET version = EXCLUDED.version,
    occurred_at = GREATEST(h.occurred_at, EXCLUDED.occurred_at),
    unbounded = EXCLUDED.unbounded OR
        (h.unbounded AND EXCLUDED.occurred_at < now() - make_interval(secs => sqlc.arg(fresh_seconds)::float8))
WHERE h.version < EXCLUDED.version
RETURNING (sqlc.arg(occurred_at)::timestamptz >= now() - make_interval(secs => sqlc.arg(fresh_seconds)::float8))::boolean AS fresh;

-- name: RequireStockVersion :exec
INSERT INTO catalog.stock_markers AS m (store_id, product_id, required_version, source_blocked)
VALUES ($1, $2, $3, $4)
ON CONFLICT (store_id, product_id) DO UPDATE
SET required_version = GREATEST(m.required_version, EXCLUDED.required_version),
    source_blocked = m.source_blocked OR EXCLUDED.source_blocked;

-- name: ClearSourceBlocks :exec
UPDATE catalog.stock_markers SET source_blocked = FALSE WHERE source_blocked;

-- name: GetStockHeartbeat :one
SELECT version, unbounded, extract(epoch FROM now() - occurred_at)::float8 AS age_seconds
FROM catalog.stock_heartbeat;

-- name: ListStockMarkers :many
SELECT m.store_id, m.product_id, m.required_version,
    (m.source_blocked OR COALESCE(p.version, 0) < m.required_version)::boolean AS blocked
FROM catalog.stock_markers AS m
LEFT JOIN catalog.inventory_projection AS p USING (store_id, product_id);

-- name: ListStockDeadLetters :many
SELECT id, status, extract(epoch FROM now() - created_at)::float8 AS age_seconds
FROM catalog.dead_letter_events
WHERE consumer_name = $1 AND status IN ('DEAD_LETTER', 'REPLAYED');

-- name: GetDeadLetterPayloads :many
SELECT id, raw_payload FROM catalog.dead_letter_events WHERE id = ANY(sqlc.arg(ids)::uuid[]);

-- name: ListProjectionVersions :many
SELECT store_id, product_id, version FROM catalog.inventory_projection
WHERE store_id = ANY(sqlc.arg(store_ids)::text[]) AND product_id = ANY(sqlc.arg(product_ids)::text[]);
