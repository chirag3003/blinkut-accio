-- name: InsertSaga :exec
INSERT INTO checkout.sagas (
    id, order_id, payment_attempt_id, current_step, status,
    correlation_id, lease_owner, lease_expires_at
)
VALUES (
    @id, @order_id, @payment_attempt_id, 'ORDER_CREATED', 'IN_PROGRESS',
    @correlation_id, @lease_owner, clock_timestamp() + make_interval(secs => @lease_seconds::double precision)
);

-- name: LockSagaByAttempt :one
-- Evaluates lease expiry after acquiring the row lock.
WITH s AS MATERIALIZED (
    SELECT id, order_id, payment_attempt_id, current_step, status,
           retry_count, next_retry_at, lease_owner, lease_expires_at, last_error
    FROM checkout.sagas
    WHERE payment_attempt_id = $1
    FOR UPDATE
)
SELECT id, order_id, payment_attempt_id, current_step, status,
       retry_count, next_retry_at, lease_owner, lease_expires_at, last_error,
       (lease_owner IS NOT NULL AND lease_expires_at > clock_timestamp())::boolean AS lease_active
FROM s;

-- name: ClaimSagaLease :execrows
UPDATE checkout.sagas
SET lease_owner = @lease_owner,
    lease_expires_at = clock_timestamp() + make_interval(secs => @lease_seconds::double precision),
    updated_at = now()
WHERE id = @id
  AND status IN ('IN_PROGRESS', 'COMPENSATING')
  AND (lease_owner IS NULL OR lease_expires_at <= clock_timestamp());

-- name: AdvanceSagaStep :execrows
UPDATE checkout.sagas
SET current_step = @next_step,
    last_error = NULL,
    updated_at = now()
WHERE id = @id
  AND current_step = @expected_step
  AND lease_owner = @lease_owner;

-- name: CompleteInitiationSagaStep :execrows
-- Next due for a provider query, or at the payment deadline if that is sooner.
UPDATE checkout.sagas s
SET current_step = 'PAYMENT_INITIATED',
    next_retry_at = least(clock_timestamp() + make_interval(secs => @reconcile_after::float8), a.payment_deadline),
    retry_count = 0,
    lease_owner = NULL,
    lease_expires_at = NULL,
    last_error = NULL,
    updated_at = now()
FROM checkout.payment_attempts a
WHERE s.id = @id AND a.id = s.payment_attempt_id
  AND s.current_step = 'INVENTORY_LOCKED'
  AND s.lease_owner = @lease_owner;

-- name: ReleaseSagaLease :execrows
UPDATE checkout.sagas
SET lease_owner = NULL,
    lease_expires_at = NULL,
    retry_count = retry_count + 1,
    last_error = @last_error,
    next_retry_at = clock_timestamp() + make_interval(secs => @delay::float8),
    updated_at = now()
WHERE id = @id
  AND lease_owner = @lease_owner;

-- name: DeleteSagasByOrder :exec
DELETE FROM checkout.sagas
WHERE order_id = $1;

-- name: RecordCapturedSaga :execrows
UPDATE checkout.sagas
SET current_step = 'PAYMENT_SUCCEEDED', next_retry_at = now(), retry_count = 0, correlation_id = @correlation_id,
    lease_owner = NULL, lease_expires_at = NULL, last_error = NULL, updated_at = now()
WHERE payment_attempt_id = @attempt_id AND current_step = 'PAYMENT_INITIATED' AND status = 'IN_PROGRESS';

-- name: ClaimConfirmations :many
WITH due AS (
    SELECT id FROM checkout.sagas
    WHERE status = 'IN_PROGRESS' AND current_step = 'PAYMENT_SUCCEEDED'
      AND next_retry_at <= now() AND (lease_owner IS NULL OR lease_expires_at <= now())
    ORDER BY next_retry_at, id
    LIMIT @batch_size FOR UPDATE SKIP LOCKED
)
UPDATE checkout.sagas s
SET lease_owner = @owner, lease_expires_at = clock_timestamp() + make_interval(secs => @ttl::float8)
FROM due, checkout.payment_attempts a
WHERE s.id = due.id AND s.payment_attempt_id = a.id
RETURNING s.id, s.order_id, s.payment_attempt_id, s.lease_owner, s.retry_count, s.correlation_id, a.reservation_id;

-- name: RetryConfirmation :execrows
UPDATE checkout.sagas
SET lease_owner = NULL, lease_expires_at = NULL, last_error = @last_error,
    retry_count = retry_count + 1, updated_at = now(),
    next_retry_at = clock_timestamp() + make_interval(secs => @delay::float8)
WHERE id = @id AND lease_owner = @owner AND current_step = 'PAYMENT_SUCCEEDED';

-- name: CompleteConfirmation :execrows
UPDATE checkout.sagas
SET current_step = 'COMPLETED', status = 'COMPLETED', lease_owner = NULL,
    lease_expires_at = NULL, last_error = NULL, updated_at = now()
WHERE id = @id AND lease_owner = @owner AND current_step = 'INVENTORY_CONFIRMED';
