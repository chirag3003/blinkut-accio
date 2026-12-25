-- name: SchemaExists :one
SELECT EXISTS (
    SELECT 1 FROM information_schema.schemata WHERE schema_name = 'auth'
);

-- name: BulkInsertEvaluationUsers :exec
INSERT INTO auth.users (id, status, is_evaluation, created_at, updated_at, last_login_at)
SELECT unnest(sqlc.arg(ids)::uuid[]), 'ACTIVE', TRUE, sqlc.arg(created_at), sqlc.arg(created_at), sqlc.arg(created_at);

-- name: BulkInsertEvaluationSessions :exec
INSERT INTO auth.sessions (id, user_id, created_at, last_used_at, expires_at)
SELECT
    unnest(sqlc.arg(session_ids)::uuid[]),
    unnest(sqlc.arg(user_ids)::uuid[]),
    sqlc.arg(created_at)::timestamptz,
    sqlc.arg(created_at)::timestamptz,
    sqlc.arg(expires_at)::timestamptz;

-- name: DeleteExpiredEvaluationSessions :execrows
DELETE FROM auth.sessions s
USING auth.users u
WHERE s.user_id = u.id
  AND u.is_evaluation = TRUE
  AND s.expires_at <= $1;

-- name: DeleteOrphanEvaluationUsers :execrows
DELETE FROM auth.users u
WHERE u.is_evaluation = TRUE
  AND NOT EXISTS (
      SELECT 1 FROM auth.sessions s WHERE s.user_id = u.id
  );

-- name: InsertCustomer :one
INSERT INTO auth.users (id, phone, status, created_at, updated_at, last_login_at)
VALUES (sqlc.arg(id), sqlc.arg(phone), 'ACTIVE', sqlc.arg(now), sqlc.arg(now), sqlc.arg(now))
ON CONFLICT (phone) DO NOTHING
RETURNING id, name, status;

-- name: LockCustomerByPhone :one
SELECT id, name, status FROM auth.users WHERE phone = $1 FOR UPDATE;

-- name: RecordCustomerLogin :exec
UPDATE auth.users SET last_login_at = sqlc.arg(now) WHERE id = sqlc.arg(id);

-- name: InsertSession :exec
INSERT INTO auth.sessions (id, user_id, refresh_token_hash, user_agent, ip_address, created_at, last_used_at, expires_at)
VALUES (
    sqlc.arg(id), sqlc.arg(user_id), sqlc.arg(refresh_token_hash), sqlc.narg(user_agent),
    sqlc.narg(ip_address), sqlc.arg(created_at), sqlc.arg(created_at), sqlc.arg(expires_at)
);

-- name: LockSessionByRefreshHash :one
SELECT s.id, s.user_id, s.expires_at, s.revoked_at, u.status AS user_status
FROM auth.sessions s
JOIN auth.users u ON u.id = s.user_id
WHERE s.refresh_token_hash = $1
FOR UPDATE OF s;

-- name: TouchSession :exec
UPDATE auth.sessions
SET last_used_at = sqlc.arg(now)
WHERE id = sqlc.arg(id);

-- name: LockSessionForLogout :one
SELECT id, revoked_at, expires_at
FROM auth.sessions
WHERE id = sqlc.arg(id) AND user_id = sqlc.arg(user_id)
FOR UPDATE;

-- name: RevokeSession :exec
UPDATE auth.sessions
SET revoked_at = sqlc.arg(now)
WHERE id = sqlc.arg(id) AND user_id = sqlc.arg(user_id) AND revoked_at IS NULL;

-- name: LockCustomerByID :one
SELECT id FROM auth.users WHERE id = $1 FOR UPDATE;

-- name: LockUserSessionsForLogoutAll :many
SELECT id
FROM auth.sessions
WHERE user_id = sqlc.arg(user_id)
  AND (
      (revoked_at IS NULL AND (expires_at > sqlc.arg(now) OR id = sqlc.arg(current_session_id)))
      OR (revoked_at IS NOT NULL AND revoked_at > sqlc.arg(revoked_cutoff))
  )
ORDER BY id
FOR UPDATE;

-- name: RevokeSessionsByIDs :exec
UPDATE auth.sessions
SET revoked_at = sqlc.arg(now)
WHERE id = ANY(sqlc.arg(ids)::uuid[]) AND revoked_at IS NULL;

-- name: ListActiveRevokedSessions :many
SELECT id, revoked_at, expires_at
FROM auth.sessions
WHERE revoked_at IS NOT NULL
  AND revoked_at > sqlc.arg(cutoff)::timestamptz
ORDER BY revoked_at ASC, id ASC;
