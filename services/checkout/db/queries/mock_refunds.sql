-- name: RequestMockRefund :one
-- Returns the refund that already has this key, trying it again if it failed.
-- No row means the payment was not captured for this amount. The provider
-- cannot see a manual capture, nor does it resolve a manual refund.
INSERT INTO checkout.mock_refunds AS r (refund_id, refund_key, payment_id, amount, status, resolves_at, correlation_id)
SELECT @refund_id, @refund_key, p.payment_id, p.amount, 'PENDING',
       CASE WHEN p.scenario <> 'manual' THEN @resolves_at::timestamptz END, @correlation_id
FROM checkout.mock_payments p
WHERE p.payment_id = @payment_id AND p.amount = @amount
  AND (p.status = 'SUCCEEDED' OR p.scenario = 'manual')
ON CONFLICT (refund_key) DO UPDATE
SET status = CASE WHEN r.status = 'FAILED' THEN 'PENDING' ELSE r.status END,
    tries = CASE WHEN r.status = 'FAILED' THEN r.tries + 1 ELSE r.tries END,
    resolves_at = CASE WHEN r.status = 'FAILED' THEN excluded.resolves_at ELSE r.resolves_at END,
    updated_at = clock_timestamp()
RETURNING *;

-- name: GetMockRefundByKey :one
SELECT * FROM checkout.mock_refunds WHERE refund_key = $1;

-- name: SettleMockRefunds :many
WITH due AS (
    SELECT refund_id FROM checkout.mock_refunds
    WHERE status = 'PENDING' AND resolves_at <= now()
    ORDER BY resolves_at, refund_id LIMIT 100 FOR UPDATE SKIP LOCKED
)
UPDATE checkout.mock_refunds r
SET status = CASE WHEN r.tries <= @failures::integer THEN 'FAILED' ELSE 'SUCCEEDED' END,
    updated_at = clock_timestamp()
FROM due, checkout.mock_payments p
WHERE r.refund_id = due.refund_id AND p.payment_id = r.payment_id
RETURNING r.status, r.amount, r.resolves_at, r.correlation_id,
          p.payment_id, p.payment_attempt_id, p.order_id, p.currency, p.scenario;
