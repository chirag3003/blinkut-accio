-- name: InsertMockPayment :one
INSERT INTO checkout.mock_payments (
    payment_id, payment_attempt_id, order_id, amount, currency, scenario, status
)
VALUES (@payment_id, @payment_attempt_id, @order_id, @amount, @currency, @scenario, 'PENDING')
ON CONFLICT (payment_attempt_id) DO NOTHING
RETURNING payment_id, payment_attempt_id, order_id, amount, currency, scenario, status, created_at;

-- name: GetMockPaymentByAttempt :one
SELECT payment_id, payment_attempt_id, order_id, amount, currency, scenario, status, created_at
FROM checkout.mock_payments
WHERE payment_attempt_id = $1;
