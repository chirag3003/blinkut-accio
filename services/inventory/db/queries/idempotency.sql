-- name: LockIdempotencyKey :exec
-- Serializes transactions using the same key until they end.
SELECT pg_advisory_xact_lock(hashtextextended(
    jsonb_build_array(@user_id::uuid, @operation::text, @key::text)::text, 0));

-- name: GetIdempotencyKey :one
SELECT fingerprint, response
FROM inventory.idempotency_keys
WHERE user_id = $1 AND operation = $2 AND key = $3 AND expires_at > clock_timestamp();

-- name: SaveIdempotencyKey :exec
-- Only an expired record can conflict: the caller holds the key lock.
INSERT INTO inventory.idempotency_keys (user_id, operation, key, fingerprint, response, expires_at)
VALUES (@user_id, @operation, @key, @fingerprint, @response,
        now() + make_interval(secs => @ttl_seconds::double precision))
ON CONFLICT (user_id, operation, key) DO UPDATE
SET fingerprint = EXCLUDED.fingerprint,
    response = EXCLUDED.response,
    created_at = EXCLUDED.created_at,
    expires_at = EXCLUDED.expires_at;

-- name: DeleteExpiredIdempotencyKeys :execrows
DELETE FROM inventory.idempotency_keys
WHERE ctid IN (
    SELECT ctid FROM inventory.idempotency_keys
    WHERE expires_at <= now()
    LIMIT 1000 FOR UPDATE SKIP LOCKED
);
