-- name: LockLiveReservation :one
-- The outer query reads the clock after the row lock is granted.
WITH live AS MATERIALIZED (
    SELECT id, store_id, qty, status, expires_at
    FROM inventory.reservations
    WHERE user_id = $1 AND product_id = $2 AND status IN ('ACTIVE', 'PAYMENT_PENDING')
    FOR UPDATE
)
SELECT id, store_id, qty, status, (expires_at <= clock_timestamp())::boolean AS overdue
FROM live;

-- name: ClaimReservation :execrows
-- Waits for a concurrent claim of the same customer and product. No row means
-- that claim won and its reservation is now visible.
INSERT INTO inventory.reservations (
    id, user_id, store_id, product_id, qty, unit_price, price_version, status, expires_at
)
VALUES (
    @id, @user_id, @store_id, @product_id, @qty, @unit_price, @price_version, 'ACTIVE',
    now() + make_interval(secs => @ttl_seconds::double precision)
)
ON CONFLICT (user_id, product_id) WHERE status IN ('ACTIVE', 'PAYMENT_PENDING') DO NOTHING;

-- name: ListLiveReservationsForStockForUpdate :many
SELECT id, qty
FROM inventory.reservations
WHERE store_id = $1 AND product_id = $2 AND status IN ('ACTIVE', 'PAYMENT_PENDING')
ORDER BY id
FOR UPDATE;

-- name: ExpireReservation :execrows
UPDATE inventory.reservations
SET status = 'EXPIRED', updated_at = now()
WHERE id = $1 AND status IN ('ACTIVE', 'PAYMENT_PENDING');

-- name: RepriceReservation :exec
UPDATE inventory.reservations
SET unit_price = $2, price_version = $3
WHERE id = $1;
