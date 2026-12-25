-- name: ListCartReservations :many
SELECT r.id, r.product_id, r.store_id, p.name, p.image_url, r.qty, r.unit_price,
       r.status, r.expires_at, r.payment_deadline, statement_timestamp()::timestamptz AS server_time
FROM inventory.reservations r
JOIN inventory.product_projection p ON p.product_id = r.product_id
WHERE r.user_id = $1 AND r.status IN ('ACTIVE', 'PAYMENT_PENDING')
  AND CASE r.status WHEN 'ACTIVE' THEN r.expires_at ELSE r.payment_deadline END > statement_timestamp()
ORDER BY r.created_at, r.id;

-- name: LockOwnedReservation :one
-- Read the clock after acquiring the reservation row lock.
WITH locked AS MATERIALIZED (
    SELECT id, store_id, product_id, qty, unit_price, status, expires_at
    FROM inventory.reservations
    WHERE id = $1 AND user_id = $2
    FOR UPDATE
)
SELECT id, store_id, product_id, qty, unit_price, status, expires_at,
       (expires_at <= clock_timestamp())::boolean AS active_overdue
FROM locked;

-- name: SetReservationQuantity :exec
UPDATE inventory.reservations
SET qty = $2, updated_at = clock_timestamp()
WHERE id = $1;

-- name: MoveReservation :execrows
-- The expected source store guards the transfer. Price and deadline stay.
UPDATE inventory.reservations
SET store_id = @destination, updated_at = clock_timestamp()
WHERE id = @id AND store_id = @source AND status = 'ACTIVE';
