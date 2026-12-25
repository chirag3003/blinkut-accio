-- name: RecordPaymentFailure :execrows
UPDATE checkout.payment_attempts
SET payment_status = 'FAILED', updated_at = clock_timestamp()
WHERE id = $1 AND payment_status = 'PENDING';

-- name: RecordFailedSaga :execrows
UPDATE checkout.sagas
SET current_step = 'COMPENSATING_FAILURE',
    status = 'COMPENSATING',
    next_retry_at = now(),
    retry_count = 0,
    correlation_id = @correlation_id,
    lease_owner = NULL,
    lease_expires_at = NULL,
    last_error = NULL,
    updated_at = now()
WHERE payment_attempt_id = @attempt_id
  AND current_step = 'PAYMENT_INITIATED'
  AND status = 'IN_PROGRESS';

-- name: ClaimFailureCompensations :many
WITH due AS (
    SELECT id FROM checkout.sagas
    WHERE status = 'COMPENSATING'
      AND current_step = 'COMPENSATING_FAILURE'
      AND next_retry_at <= now()
      AND (lease_owner IS NULL OR lease_expires_at <= now())
    ORDER BY next_retry_at, id
    LIMIT @batch_size
    FOR UPDATE SKIP LOCKED
)
UPDATE checkout.sagas s
SET lease_owner = @owner,
    lease_expires_at = clock_timestamp() + make_interval(secs => @ttl::float8)
FROM due, checkout.payment_attempts a
WHERE s.id = due.id AND s.payment_attempt_id = a.id
RETURNING s.id, s.order_id, s.payment_attempt_id, s.lease_owner, s.retry_count, s.correlation_id, a.reservation_id;

-- name: FailOrderRetryable :one
UPDATE checkout.orders
SET status = 'PAYMENT_FAILED',
    event_version = event_version + 1,
    updated_at = clock_timestamp()
WHERE id = @id
  AND status = 'PENDING'
  AND current_attempt_id = @attempt_id
RETURNING *;

-- name: ExpireOrderOnFailure :one
UPDATE checkout.orders
SET status = 'EXPIRED',
    event_version = event_version + 2,
    updated_at = clock_timestamp()
WHERE id = @id
  AND status = 'PENDING'
  AND current_attempt_id = @attempt_id
RETURNING *;

-- name: CompleteFailureCompensation :execrows
UPDATE checkout.sagas
SET current_step = 'COMPENSATED',
    status = 'COMPENSATED',
    lease_owner = NULL,
    lease_expires_at = NULL,
    last_error = NULL,
    updated_at = clock_timestamp()
WHERE id = @id
  AND lease_owner = @owner
  AND current_step = 'COMPENSATING_FAILURE';

-- name: RetryFailureCompensation :execrows
UPDATE checkout.sagas
SET lease_owner = NULL,
    lease_expires_at = NULL,
    last_error = @last_error,
    retry_count = retry_count + 1,
    updated_at = now(),
    next_retry_at = clock_timestamp() + make_interval(secs => @delay::float8)
WHERE id = @id
  AND lease_owner = @owner
  AND current_step = 'COMPENSATING_FAILURE';

-- name: NextAttemptNumber :one
SELECT COALESCE(MAX(attempt_number), 0)::integer + 1 AS next_number
FROM checkout.payment_attempts
WHERE order_id = $1;

-- name: StartOrderRetry :execrows
UPDATE checkout.orders
SET status = 'PROCESSING',
    current_attempt_id = @attempt_id,
    updated_at = clock_timestamp()
WHERE id = @id
  AND status = 'PAYMENT_FAILED';

-- name: PreviousPaymentAttemptID :one
SELECT id
FROM checkout.payment_attempts
WHERE order_id = @order_id AND id <> @attempt_id
ORDER BY attempt_number DESC
LIMIT 1;

-- name: DeleteIdempotencyKeysByAttempt :exec
DELETE FROM checkout.idempotency_keys
WHERE payment_attempt_id = $1;

-- name: DeleteSagaByAttempt :exec
DELETE FROM checkout.sagas
WHERE payment_attempt_id = $1;

-- name: DeletePaymentAttempt :execrows
DELETE FROM checkout.payment_attempts
WHERE id = $1 AND payment_status = 'CREATED';

-- name: RestoreOrderAfterRetryAbort :execrows
UPDATE checkout.orders
SET status = 'PAYMENT_FAILED',
    current_attempt_id = @previous_attempt_id,
    updated_at = clock_timestamp()
WHERE id = @id
  AND status = 'PROCESSING'
  AND current_attempt_id = @attempt_id;

-- name: ExpireOrderAfterRetryAbort :one
UPDATE checkout.orders
SET status = 'EXPIRED',
    current_attempt_id = @previous_attempt_id,
    event_version = event_version + 1,
    updated_at = clock_timestamp()
WHERE id = @id
  AND status = 'PROCESSING'
  AND current_attempt_id = @attempt_id
RETURNING *;

-- name: ClaimTimedOutPayments :many
-- Without a failure to back off from, next_retry_at is only the next provider
-- query, which must not delay the deadline.
WITH due AS (
    SELECT s.id
    FROM checkout.sagas s
    JOIN checkout.payment_attempts a ON a.id = s.payment_attempt_id
    WHERE s.status = 'IN_PROGRESS'
      AND s.current_step = 'PAYMENT_INITIATED'
      AND a.payment_status = 'PENDING'
      AND a.payment_deadline IS NOT NULL
      AND a.payment_deadline <= clock_timestamp()
      AND (s.retry_count = 0 OR s.next_retry_at <= clock_timestamp())
      AND (s.lease_owner IS NULL OR s.lease_expires_at <= clock_timestamp())
    ORDER BY a.payment_deadline, s.id
    LIMIT @batch_size
    FOR UPDATE OF s SKIP LOCKED
)
UPDATE checkout.sagas s
SET lease_owner = @owner,
    lease_expires_at = clock_timestamp() + make_interval(secs => @ttl::float8)
FROM due, checkout.payment_attempts a
WHERE s.id = due.id AND s.payment_attempt_id = a.id
RETURNING s.id, s.order_id, s.payment_attempt_id, s.lease_owner, s.retry_count, s.correlation_id, a.reservation_id;

-- name: ExpireOrderOnTimeout :one
UPDATE checkout.orders
SET status = 'EXPIRED',
    event_version = event_version + 1,
    updated_at = clock_timestamp()
WHERE id = @id
  AND status = 'PENDING'
  AND current_attempt_id = @attempt_id
RETURNING *;

-- name: RecordPaymentTimeout :execrows
UPDATE checkout.payment_attempts
SET payment_status = 'TIMED_OUT',
    updated_at = clock_timestamp()
WHERE id = $1
  AND payment_status = 'PENDING';

-- name: CompleteTimeoutSaga :execrows
UPDATE checkout.sagas
SET current_step = 'FAILED',
    status = 'FAILED',
    lease_owner = NULL,
    lease_expires_at = NULL,
    last_error = NULL,
    updated_at = clock_timestamp()
WHERE id = @id
  AND lease_owner = @owner
  AND current_step = 'PAYMENT_INITIATED'
  AND status = 'IN_PROGRESS';

-- name: RetryTimeout :execrows
UPDATE checkout.sagas
SET lease_owner = NULL,
    lease_expires_at = NULL,
    last_error = @last_error,
    retry_count = retry_count + 1,
    updated_at = now(),
    next_retry_at = clock_timestamp() + make_interval(secs => @delay::float8)
WHERE id = @id
  AND lease_owner = @owner
  AND current_step = 'PAYMENT_INITIATED';
