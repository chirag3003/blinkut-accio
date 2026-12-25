-- name: ReceiveWebhook :exec
INSERT INTO checkout.webhook_inbox (
    event_id, event_type, order_id, payment_attempt_id, payment_id, payload, correlation_id
) VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (event_id) DO NOTHING;

-- name: ClaimReceipts :many
WITH due AS (
    SELECT event_id FROM checkout.webhook_inbox
    WHERE status = 'RECEIVED' AND next_retry_at <= now()
      AND (lease_owner IS NULL OR lease_expires_at <= now())
    ORDER BY next_retry_at, event_id
    LIMIT @batch_size FOR UPDATE SKIP LOCKED
)
UPDATE checkout.webhook_inbox i
SET lease_owner = @owner, lease_expires_at = clock_timestamp() + make_interval(secs => @ttl::float8)
FROM due WHERE i.event_id = due.event_id
RETURNING i.*;

-- name: MarkReceiptProcessed :execrows
UPDATE checkout.webhook_inbox
SET status = 'PROCESSED', processed_at = clock_timestamp(), lease_owner = NULL,
    lease_expires_at = NULL, last_error = NULL
WHERE event_id = @event_id AND lease_owner = @owner AND status = 'RECEIVED';

-- name: RescheduleReceipt :execrows
UPDATE checkout.webhook_inbox
SET status = @status, attempt_count = @attempt_count, last_error = @last_error,
    lease_owner = NULL, lease_expires_at = NULL,
    next_retry_at = clock_timestamp() + make_interval(secs => @delay::float8)
WHERE event_id = @event_id AND lease_owner = @owner AND status = 'RECEIVED';
