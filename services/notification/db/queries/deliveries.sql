-- name: InsertDeliveryJob :execrows
INSERT INTO notification.deliveries (
    id, event_id, user_id, channel, order_id, aggregate_version,
    payment_attempt_id, refund_id, notification_type, payload
) VALUES (
    @id, @event_id, @user_id, @channel, @order_id, @aggregate_version,
    @payment_attempt_id, @refund_id, @notification_type, @payload
)
ON CONFLICT (event_id, user_id, channel) DO NOTHING;

-- name: ClaimJobs :many
WITH due AS (
    SELECT id, attempt_count AS previous_attempts
    FROM notification.deliveries
    WHERE (status IN ('PENDING', 'FAILED') AND next_retry_at <= clock_timestamp())
       OR (status = 'PROCESSING' AND lease_expires_at <= clock_timestamp())
    ORDER BY next_retry_at, id
    LIMIT @batch_size
    FOR UPDATE SKIP LOCKED
)
UPDATE notification.deliveries d
SET status = 'PROCESSING',
    lease_owner = @owner,
    lease_expires_at = clock_timestamp() + make_interval(secs => @ttl::float8),
    attempt_count = CASE WHEN d.attempt_count < @max_attempts::integer
                         THEN d.attempt_count + 1 ELSE d.attempt_count END
FROM due WHERE d.id = due.id
RETURNING d.id, d.event_id, d.user_id, d.channel, d.order_id, d.aggregate_version,
          d.payment_attempt_id, d.refund_id, d.notification_type, d.payload,
          d.attempt_count, d.lease_owner, due.previous_attempts;

-- name: SaveDeliveryResult :one
-- A superseded job is never retried or dead-lettered. A message that did go out
-- is still recorded as DELIVERED.
UPDATE notification.deliveries
SET status = CASE WHEN superseded_at IS NOT NULL AND @status::text <> 'DELIVERED'
                  THEN 'SUPERSEDED' ELSE @status::text END,
    last_error = @last_error,
    lease_owner = NULL,
    lease_expires_at = NULL,
    delivered_at = CASE WHEN @status::text = 'DELIVERED' THEN COALESCE(@delivered_at, clock_timestamp()) ELSE delivered_at END,
    next_retry_at = CASE WHEN @status::text = 'FAILED' THEN clock_timestamp() + make_interval(secs => @delay::float8) ELSE next_retry_at END
WHERE id = @id AND lease_owner = @owner AND status = 'PROCESSING'
RETURNING status;

-- name: LockOrderDecisions :exec
-- Serializes every suppression decision about one order until commit.
SELECT pg_advisory_xact_lock(hashtextextended('notification.order:' || CAST(sqlc.arg(order_id)::uuid AS text), 0));

-- name: ListOrderJobs :many
SELECT id, notification_type, aggregate_version, payment_attempt_id, refund_id, superseded_at
FROM notification.deliveries
WHERE order_id = @order_id;

-- name: SupersedeJobs :many
-- A job that is waiting becomes SUPERSEDED. One that a worker holds, or a dead
-- letter, is only stamped: the worker or a replay reads superseded_at.
UPDATE notification.deliveries
SET superseded_at = clock_timestamp(),
    status = CASE WHEN status IN ('PENDING', 'FAILED') THEN 'SUPERSEDED' ELSE status END
WHERE id = ANY(@ids::uuid[]) AND superseded_at IS NULL AND status <> 'DELIVERED'
RETURNING id, notification_type;

-- name: IsJobSuperseded :one
SELECT (superseded_at IS NOT NULL)::boolean AS superseded FROM notification.deliveries WHERE id = @id;
