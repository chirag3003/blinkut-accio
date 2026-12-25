-- name: LockIdempotencyKey :exec
-- Serializes transactions using the same customer idempotency key.
SELECT pg_advisory_xact_lock(hashtextextended(
    jsonb_build_array(@user_id::uuid, @idempotency_key::text)::text, 1));

-- name: LockReservationCheckout :exec
-- Serializes competing checkouts for the same reservation.
SELECT pg_advisory_xact_lock(hashtextextended(
    jsonb_build_array('reservation', @reservation_id::uuid)::text, 2));

-- name: GetIdempotencyKey :one
SELECT user_id, idempotency_key, request_hash, order_id, payment_attempt_id, status
FROM checkout.idempotency_keys
WHERE user_id = $1 AND idempotency_key = $2;

-- name: InsertIdempotencyKey :exec
INSERT INTO checkout.idempotency_keys (
    user_id, idempotency_key, request_hash, order_id, payment_attempt_id, status
)
VALUES (@user_id, @idempotency_key, @request_hash, @order_id, @payment_attempt_id, @status);

-- name: CompleteIdempotencyKeysByAttempt :exec
UPDATE checkout.idempotency_keys
SET status = 'COMPLETED',
    updated_at = now()
WHERE payment_attempt_id = $1
  AND status = 'PROCESSING';

-- name: DeleteIdempotencyKeysByOrder :exec
DELETE FROM checkout.idempotency_keys
WHERE order_id = $1;
