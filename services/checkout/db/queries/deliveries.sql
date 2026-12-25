-- name: ScheduleDelivery :exec
INSERT INTO checkout.mock_webhook_deliveries
    (event_id, event_type, payment_id, payload, correlation_id, scheduled_at, next_retry_at)
VALUES (@event_id, @event_type, @payment_id, @payload, @correlation_id, @scheduled_at, @scheduled_at);

-- name: ClaimDeliveries :many
WITH due AS (
    SELECT d.id, d.attempt_count AS previous_attempts FROM checkout.mock_webhook_deliveries d
    JOIN checkout.mock_payments p USING (payment_id)
    WHERE d.status = 'PENDING' AND d.next_retry_at <= now() AND p.status != 'PENDING'
      AND (d.lease_owner IS NULL OR d.lease_expires_at <= now())
    ORDER BY d.next_retry_at, d.id
    LIMIT @batch_size FOR UPDATE OF d SKIP LOCKED
)
UPDATE checkout.mock_webhook_deliveries d
SET lease_owner = @owner, lease_expires_at = clock_timestamp() + make_interval(secs => @ttl::float8),
    attempt_count = CASE WHEN d.attempt_count < @max_attempts::integer
                         THEN d.attempt_count + 1 ELSE d.attempt_count END
FROM due WHERE d.id = due.id
RETURNING d.id, d.lease_owner, d.payload, d.correlation_id, d.attempt_count, due.previous_attempts;

-- name: SaveDeliveryResult :execrows
UPDATE checkout.mock_webhook_deliveries
SET status = @status, last_error = @last_error, lease_owner = NULL, lease_expires_at = NULL,
    delivered_at = CASE WHEN @status = 'DELIVERED' THEN clock_timestamp() END,
    next_retry_at = clock_timestamp() + make_interval(secs => @delay::float8)
WHERE id = @id AND lease_owner = @owner AND status = 'PENDING';
