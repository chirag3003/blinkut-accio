-- name: InsertPaymentAttempt :exec
INSERT INTO checkout.payment_attempts (
    id, order_id, attempt_number, reservation_id, payment_status, refund_status
)
VALUES (@id, @order_id, @attempt_number, @reservation_id, 'CREATED', 'NONE');

-- name: GetPaymentAttempt :one
SELECT id, order_id, attempt_number, provider_payment_id, reservation_id,
       store_id, product_id, product_name, qty, unit_price, price_version, amount,
       currency, payment_status, refund_status, payment_deadline,
       refund_id, refund_reason, refund_requested_at, refunded_at, created_at, updated_at
FROM checkout.payment_attempts
WHERE id = $1;

-- name: SaveAttemptSnapshot :execrows
UPDATE checkout.payment_attempts
SET store_id = @store_id,
    product_id = @product_id,
    product_name = @product_name,
    qty = @qty,
    unit_price = @unit_price,
    price_version = @price_version,
    amount = @amount,
    currency = @currency,
    payment_deadline = @payment_deadline,
    updated_at = now()
WHERE id = @id
  AND payment_status = 'CREATED'
  AND store_id IS NULL;

-- name: TransitionAttemptToPending :execrows
UPDATE checkout.payment_attempts
SET payment_status = 'PENDING',
    provider_payment_id = @provider_payment_id,
    updated_at = now()
WHERE id = @id
  AND payment_status = 'CREATED';

-- name: DeleteAttemptsByOrder :exec
DELETE FROM checkout.payment_attempts
WHERE order_id = $1;

-- name: LockPaymentAttempt :one
SELECT * FROM checkout.payment_attempts WHERE id = $1 FOR UPDATE;

-- name: RecordPaymentSuccess :execrows
UPDATE checkout.payment_attempts
SET payment_status = 'SUCCEEDED', updated_at = clock_timestamp()
WHERE id = $1 AND payment_status = 'PENDING';
