-- name: ClaimTimedOutQueries :many
WITH due AS (
    SELECT id FROM checkout.sagas
    WHERE status = 'FAILED' AND next_retry_at <= now()
      AND (lease_owner IS NULL OR lease_expires_at <= now())
    ORDER BY next_retry_at, id
    LIMIT @batch_size FOR UPDATE SKIP LOCKED
)
UPDATE checkout.sagas s
SET lease_owner = @owner, lease_expires_at = clock_timestamp() + make_interval(secs => @ttl::float8)
FROM due WHERE s.id = due.id
RETURNING s.id, s.order_id, s.payment_attempt_id, s.lease_owner, s.retry_count, s.correlation_id,
          clock_timestamp()::timestamptz AS claimed_at;

-- name: ScheduleTimedOutQuery :exec
-- The provider answered that nothing was captured. Waits as long again as the
-- payment is overdue, so queries thin out quickly. Only such an answer to a
-- query made after the window ends the queries.
UPDATE checkout.sagas s
SET lease_owner = NULL, lease_expires_at = NULL, updated_at = now(),
    retry_count = 0, last_error = NULL,
    next_retry_at = CASE WHEN sqlc.arg(claimed_at)::timestamptz < a.payment_deadline + make_interval(secs => @late_window::float8)
                         THEN clock_timestamp() + greatest(make_interval(secs => @every::float8), clock_timestamp() - a.payment_deadline)
                         ELSE 'infinity' END
FROM checkout.payment_attempts a
WHERE s.id = @id AND a.id = s.payment_attempt_id AND s.lease_owner = @owner AND s.status = 'FAILED';

-- name: RetryTimedOutQuery :exec
-- Whether the payment was captured is unknown, so the window does not apply.
UPDATE checkout.sagas
SET lease_owner = NULL, lease_expires_at = NULL, last_error = @last_error,
    retry_count = retry_count + 1, updated_at = now(),
    next_retry_at = clock_timestamp() + make_interval(secs => @delay::float8)
WHERE id = @id AND lease_owner = @owner AND status = 'FAILED';
