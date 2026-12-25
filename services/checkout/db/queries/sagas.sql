-- name: InsertSaga :exec
INSERT INTO checkout.sagas (
    id, order_id, payment_attempt_id, current_step, status,
    lease_owner, lease_expires_at
)
VALUES (
    @id, @order_id, @payment_attempt_id, 'ORDER_CREATED', 'IN_PROGRESS',
    @lease_owner, clock_timestamp() + make_interval(secs => @lease_seconds::double precision)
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
UPDATE checkout.sagas
SET current_step = 'PAYMENT_INITIATED',
    lease_owner = NULL,
    lease_expires_at = NULL,
    last_error = NULL,
    updated_at = now()
WHERE id = @id
  AND current_step = 'INVENTORY_LOCKED'
  AND lease_owner = @lease_owner;

-- name: ReleaseSagaLease :execrows
UPDATE checkout.sagas
SET lease_owner = NULL,
    lease_expires_at = NULL,
    retry_count = retry_count + 1,
    last_error = @last_error,
    next_retry_at = clock_timestamp(),
    updated_at = now()
WHERE id = @id
  AND lease_owner = @lease_owner;

-- name: DeleteSagasByOrder :exec
DELETE FROM checkout.sagas
WHERE order_id = $1;
