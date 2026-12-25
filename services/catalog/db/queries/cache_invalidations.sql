-- name: TakeCacheInvalidations :many
-- SKIP LOCKED lets replicas share the work. The rows stay until the caller
-- commits.
DELETE FROM catalog.cache_invalidations
WHERE id IN (
    SELECT id FROM catalog.cache_invalidations ORDER BY id LIMIT 100 FOR UPDATE SKIP LOCKED
)
RETURNING cache_name, entry_id, created_at;

-- name: QueueStockRefresh :exec
INSERT INTO catalog.cache_invalidations (cache_name, entry_id)
VALUES ('stock', $1);
