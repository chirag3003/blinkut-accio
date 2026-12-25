-- name: ClaimDueSagas :many
-- PAYMENT_SUCCEEDED belongs to ClaimConfirmations. Compensation is claimed by
-- its own worker. Read other tables only after this commits: a saga released
-- while we claim it may be newer than the snapshot this statement reads.
WITH due AS (
    SELECT id FROM checkout.sagas
    WHERE status = 'IN_PROGRESS'
      AND current_step IN ('ORDER_CREATED', 'INVENTORY_LOCKED', 'PAYMENT_INITIATED')
      AND next_retry_at <= now() AND (lease_owner IS NULL OR lease_expires_at <= now())
    ORDER BY next_retry_at, id
    LIMIT @batch_size FOR UPDATE SKIP LOCKED
)
UPDATE checkout.sagas s
SET lease_owner = @owner, lease_expires_at = clock_timestamp() + make_interval(secs => @ttl::float8)
FROM due WHERE s.id = due.id
RETURNING s.id, s.order_id, s.payment_attempt_id, s.current_step, s.lease_owner, s.retry_count, s.correlation_id;

-- name: RenewSagaLeases :exec
UPDATE checkout.sagas
SET lease_expires_at = clock_timestamp() + make_interval(secs => @ttl::float8)
WHERE lease_owner = @owner AND status IN ('IN_PROGRESS', 'COMPENSATING');

-- name: GetInitiation :one
-- What an interrupted request knew: its caller, reservation, key and snapshot.
SELECT o.user_id, o.reservation_id, o.event_version, a.amount, a.currency, a.payment_deadline, k.idempotency_key
FROM checkout.payment_attempts a
JOIN checkout.orders o ON o.id = a.order_id
JOIN checkout.idempotency_keys k ON k.payment_attempt_id = a.id AND k.status = 'PROCESSING'
WHERE a.id = $1
LIMIT 1;

-- name: ScheduleNextQuery :execrows
-- Counts whole intervals from the previous due time, so the gap between scans
-- does not stretch the interval. Due at once from the payment deadline on, for
-- the expiry worker. No-op once an outcome has moved the saga on.
WITH schedule AS (SELECT @every::float8 AS every)
UPDATE checkout.sagas s
SET lease_owner = NULL, lease_expires_at = NULL, last_error = @last_error, updated_at = now(),
    retry_count = CASE WHEN @failed::boolean THEN s.retry_count + 1 ELSE 0 END,
    next_retry_at = least(s.next_retry_at + make_interval(secs => every * greatest(1,
        ceil(extract(epoch FROM clock_timestamp() - s.next_retry_at)::float8 / every))),
        greatest(a.payment_deadline, clock_timestamp()))
FROM schedule, checkout.payment_attempts a
WHERE s.id = @id AND a.id = s.payment_attempt_id AND s.lease_owner = @owner AND s.current_step = 'PAYMENT_INITIATED';

-- name: BeginCompensation :execrows
-- Inventory definitively refused to sell to a captured attempt.
UPDATE checkout.sagas
SET current_step = 'COMPENSATING_REFUND', status = 'COMPENSATING', last_error = @reason,
    lease_owner = NULL, lease_expires_at = NULL, retry_count = 0,
    next_retry_at = clock_timestamp(), updated_at = now()
WHERE id = @id AND lease_owner = @owner AND current_step = 'PAYMENT_SUCCEEDED';

-- name: ListStuckSagas :many
SELECT order_id, payment_attempt_id, current_step, retry_count, last_error, correlation_id,
       count(*) OVER () AS total
FROM checkout.sagas
WHERE (status IN ('IN_PROGRESS', 'COMPENSATING')
       AND (retry_count >= @retries::integer OR next_retry_at <= now() - make_interval(secs => @overdue::float8)))
   OR (status = 'FAILED' AND next_retry_at < 'infinity' AND retry_count >= @retries::integer) -- Late captures.
ORDER BY created_at, id
LIMIT 20;

-- name: CountDeadLetters :one
SELECT (SELECT count(*) FROM checkout.webhook_inbox WHERE status = 'DEAD_LETTER') AS receipts,
       (SELECT count(*) FROM checkout.mock_webhook_deliveries WHERE status = 'DEAD_LETTER') AS deliveries;
