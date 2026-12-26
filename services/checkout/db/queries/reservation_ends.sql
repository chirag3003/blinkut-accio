-- name: RecordReservationEnd :execrows
INSERT INTO checkout.reservation_ends (event_id, reservation_id, event_type)
VALUES ($1, $2, $3)
ON CONFLICT (event_id) DO NOTHING;

-- name: GetReservationEnd :one
SELECT event_id, reservation_id, event_type FROM checkout.reservation_ends
WHERE reservation_id = $1
LIMIT 1;

-- name: CloseRetryableOrder :one
UPDATE checkout.orders
SET status = @status, event_version = event_version + 1, updated_at = clock_timestamp()
WHERE id = @id AND status = 'PAYMENT_FAILED'
RETURNING *;

-- name: ReconcilePaymentNow :exec
-- A pending payment whose reservation is gone need not wait for its next query.
UPDATE checkout.sagas
SET next_retry_at = least(next_retry_at, clock_timestamp())
WHERE payment_attempt_id = $1 AND current_step = 'PAYMENT_INITIATED' AND status = 'IN_PROGRESS';

-- name: ListLapsedRetryableOrders :many
-- Retryable orders whose reservation must have ended by now.
SELECT o.id, o.reservation_id, o.current_attempt_id, s.correlation_id
FROM checkout.orders o
JOIN checkout.sagas s ON s.payment_attempt_id = o.current_attempt_id
WHERE o.status = 'PAYMENT_FAILED' AND o.id > @after
  AND o.reservation_expires_at <= now() - make_interval(secs => @grace::float8)
ORDER BY o.id
LIMIT @batch_size;
