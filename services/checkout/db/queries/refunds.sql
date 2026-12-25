-- name: RecordLateCapture :execrows
UPDATE checkout.payment_attempts
SET payment_status = 'SUCCEEDED', updated_at = clock_timestamp()
WHERE id = $1 AND payment_status IN ('FAILED', 'TIMED_OUT');

-- name: RecordLateCaptureSaga :execrows
-- Only once the failure or timeout itself has been dealt with.
UPDATE checkout.sagas
SET current_step = 'COMPENSATING_REFUND', status = 'COMPENSATING', last_error = 'LATE_CAPTURE',
    lease_owner = NULL, lease_expires_at = NULL, retry_count = 0, correlation_id = @correlation_id,
    next_retry_at = clock_timestamp(), updated_at = now()
WHERE payment_attempt_id = @attempt_id AND current_step IN ('COMPENSATED', 'FAILED');

-- name: ClaimRefunds :many
WITH due AS (
    SELECT id FROM checkout.sagas
    WHERE status = 'COMPENSATING' AND current_step = 'COMPENSATING_REFUND'
      AND next_retry_at <= now() AND (lease_owner IS NULL OR lease_expires_at <= now())
    ORDER BY next_retry_at, id
    LIMIT @batch_size FOR UPDATE SKIP LOCKED
)
UPDATE checkout.sagas s
SET lease_owner = @owner, lease_expires_at = clock_timestamp() + make_interval(secs => @ttl::float8)
FROM due WHERE s.id = due.id
RETURNING s.id, s.order_id, s.payment_attempt_id, s.lease_owner, s.retry_count, s.last_error, s.correlation_id;

-- name: BeginRefund :one
UPDATE checkout.payment_attempts
SET refund_status = 'PENDING', refund_reason = @reason, refund_requested_at = clock_timestamp(),
    updated_at = clock_timestamp()
WHERE id = @id AND payment_status = 'SUCCEEDED' AND refund_status = 'NONE'
RETURNING *;

-- name: RepeatFailedRefund :execrows
UPDATE checkout.payment_attempts
SET refund_status = 'PENDING', updated_at = clock_timestamp()
WHERE id = $1 AND refund_status = 'FAILED';

-- name: OpenOrderRefund :one
-- The order follows its attempt's refund only if nothing can fulfil it any
-- more: it is closed, or Inventory refused the payment it was waiting for.
UPDATE checkout.orders
SET status = CASE WHEN status IN ('EXPIRED', 'CANCELLED', 'REFUND_PENDING', 'REFUNDED')
                    OR (status = 'PENDING' AND current_attempt_id = @attempt_id)
                  THEN 'REFUND_PENDING' ELSE status END,
    event_version = event_version + 1, updated_at = clock_timestamp()
WHERE id = @id AND fulfilling_attempt_id IS DISTINCT FROM @attempt_id
RETURNING *;

-- name: CompleteOrderRefund :one
UPDATE checkout.orders o
SET status = CASE WHEN o.status = 'REFUND_PENDING' AND NOT EXISTS (
                      SELECT 1 FROM checkout.payment_attempts a
                      WHERE a.order_id = o.id AND a.payment_status = 'SUCCEEDED' AND a.refund_status <> 'REFUNDED')
                  THEN 'REFUNDED' ELSE o.status END,
    event_version = o.event_version + 1, updated_at = clock_timestamp()
WHERE o.id = $1
RETURNING *;

-- name: ShowRefundOnClosedOrder :exec
UPDATE checkout.orders o
SET status = CASE WHEN captured.unresolved THEN 'REFUND_PENDING' ELSE 'REFUNDED' END,
    updated_at = clock_timestamp()
FROM (SELECT a.order_id, bool_or(a.refund_status <> 'REFUNDED') AS unresolved
      FROM checkout.payment_attempts a
      WHERE a.order_id = $1 AND a.payment_status = 'SUCCEEDED'
      GROUP BY a.order_id) captured
WHERE o.id = captured.order_id AND o.status IN ('EXPIRED', 'CANCELLED');

-- name: HasUnresolvedRefund :one
-- For an order without a sale, where every captured payment is owed back.
SELECT EXISTS (SELECT 1 FROM checkout.payment_attempts
    WHERE order_id = $1 AND payment_status = 'SUCCEEDED' AND refund_status <> 'REFUNDED');

-- name: SaveRefundID :execrows
UPDATE checkout.payment_attempts
SET refund_id = @refund_id, updated_at = clock_timestamp()
WHERE id = @id AND refund_status = 'PENDING';

-- name: ScheduleRefundQuery :execrows
UPDATE checkout.sagas
SET lease_owner = NULL, lease_expires_at = NULL, last_error = NULL, updated_at = now(),
    next_retry_at = clock_timestamp() + make_interval(secs => @delay::float8)
WHERE id = @id AND lease_owner = @owner AND current_step = 'COMPENSATING_REFUND';

-- name: RetryRefund :execrows
UPDATE checkout.sagas
SET lease_owner = NULL, lease_expires_at = NULL, last_error = @last_error,
    retry_count = retry_count + 1, updated_at = now(),
    next_retry_at = clock_timestamp() + make_interval(secs => @delay::float8)
WHERE id = @id AND lease_owner = @owner AND current_step = 'COMPENSATING_REFUND';

-- name: RecordRefundSuccess :one
UPDATE checkout.payment_attempts
SET refund_status = 'REFUNDED', refund_id = @refund_id, refunded_at = clock_timestamp(),
    updated_at = clock_timestamp()
WHERE id = @id AND payment_status = 'SUCCEEDED' AND refund_status IN ('PENDING', 'FAILED')
RETURNING *;

-- name: CompleteRefundSaga :execrows
UPDATE checkout.sagas
SET current_step = 'COMPENSATED', status = 'COMPENSATED', lease_owner = NULL,
    lease_expires_at = NULL, last_error = NULL, updated_at = now()
WHERE payment_attempt_id = $1 AND current_step = 'COMPENSATING_REFUND';

-- name: RecordRefundFailure :execrows
UPDATE checkout.payment_attempts
SET refund_status = 'FAILED', refund_id = @refund_id, updated_at = clock_timestamp()
WHERE id = @id AND refund_status = 'PENDING';

-- name: RecordFailedRefundSaga :execrows
UPDATE checkout.sagas
SET lease_owner = NULL, lease_expires_at = NULL, last_error = 'REFUND_FAILED',
    retry_count = retry_count + 1, updated_at = now(),
    next_retry_at = clock_timestamp() + make_interval(secs => @delay::float8)
WHERE payment_attempt_id = @attempt_id AND current_step = 'COMPENSATING_REFUND';
