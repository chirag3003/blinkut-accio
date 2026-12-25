-- name: InsertMockPayment :one
INSERT INTO checkout.mock_payments (
    payment_id, payment_attempt_id, order_id, amount, currency, scenario, status, resolves_at
)
VALUES (@payment_id, @payment_attempt_id, @order_id, @amount, @currency, @scenario, 'PENDING', @resolves_at)
ON CONFLICT (payment_attempt_id) DO NOTHING
RETURNING *;

-- name: GetMockPaymentByAttempt :one
SELECT *
FROM checkout.mock_payments
WHERE payment_attempt_id = $1;

-- name: ResolveMockPayments :exec
WITH due AS (
    SELECT payment_id FROM checkout.mock_payments
    WHERE status = 'PENDING' AND resolves_at <= now()
    ORDER BY resolves_at, payment_id LIMIT @batch_size FOR UPDATE SKIP LOCKED
)
UPDATE checkout.mock_payments p
SET status = CASE WHEN scenario = 'failure' THEN 'FAILED' ELSE 'SUCCEEDED' END,
    updated_at = clock_timestamp()
FROM due WHERE p.payment_id = due.payment_id;
