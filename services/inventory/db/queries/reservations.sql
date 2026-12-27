-- name: LockLiveReservation :one
-- The outer query reads the clock after the row lock is granted. A pending
-- payment is overdue at its payment deadline, not at the original one.
WITH live AS MATERIALIZED (
    SELECT id, store_id, qty, status, expires_at, payment_deadline
    FROM inventory.reservations
    WHERE user_id = $1 AND product_id = $2 AND status IN ('ACTIVE', 'PAYMENT_PENDING')
    FOR UPDATE
)
SELECT id, store_id, qty, status, expires_at,
    COALESCE(CASE status WHEN 'ACTIVE' THEN expires_at ELSE payment_deadline END <= clock_timestamp(), FALSE)::boolean AS overdue
FROM live;

-- name: ClaimReservation :one
-- Waits for a concurrent claim of the same customer and product. No row means
-- that claim won and its reservation is now visible.
INSERT INTO inventory.reservations (
    id, user_id, store_id, product_id, qty, unit_price, price_version, status, expires_at
)
VALUES (
    @id, @user_id, @store_id, @product_id, @qty, @unit_price, @price_version, 'ACTIVE',
    now() + make_interval(secs => @ttl_seconds::double precision)
)
ON CONFLICT (user_id, product_id) WHERE status IN ('ACTIVE', 'PAYMENT_PENDING') DO NOTHING
RETURNING expires_at;

-- name: LockLiveReservationsOfStock :exec
SELECT id
FROM inventory.reservations
WHERE store_id = $1 AND product_id = $2 AND status IN ('ACTIVE', 'PAYMENT_PENDING')
ORDER BY id
FOR UPDATE;

-- name: ExpireLiveReservationsOfStock :many
-- Ends every live reservation of a stock row that the caller has locked. A
-- reservation made since the caller locked the others may already be locked by
-- a session that waits for the stock row, so this never waits for one.
WITH live AS MATERIALIZED (
    SELECT h.id FROM inventory.reservations h
    WHERE h.store_id = $1 AND h.product_id = $2 AND h.status IN ('ACTIVE', 'PAYMENT_PENDING')
    FOR UPDATE NOWAIT
)
UPDATE inventory.reservations r
SET status = 'EXPIRED', updated_at = clock_timestamp()
FROM live
WHERE r.id = live.id
RETURNING r.id, r.qty;

-- name: EndReservation :one
-- The only way out of a live status. Check both expiry and confirmation
-- deadlines after acquiring the row lock.
WITH live AS MATERIALIZED (
    SELECT h.id AS live_id, h.status AS live_status, h.expires_at, h.payment_deadline
    FROM inventory.reservations h
    WHERE h.id = @id AND h.status IN ('ACTIVE', 'PAYMENT_PENDING')
    FOR NO KEY UPDATE
)
UPDATE inventory.reservations r
SET status = @status, updated_at = clock_timestamp()
FROM live
WHERE r.id = live.live_id
  AND (@status <> 'CONFIRMED'
       OR (live.live_status = 'PAYMENT_PENDING' AND live.payment_deadline > clock_timestamp()))
  AND (NOT @only_if_due::boolean
       OR CASE live.live_status WHEN 'ACTIVE' THEN live.expires_at ELSE live.payment_deadline END <= clock_timestamp())
RETURNING r.store_id, r.product_id, r.qty;

-- name: ClaimDueActiveReservations :many
-- SKIP LOCKED leaves rows another sweeper or request holds to their owner.
SELECT id, store_id, product_id
FROM inventory.reservations
WHERE status = 'ACTIVE' AND expires_at <= now()
ORDER BY expires_at, id
LIMIT @batch_size
FOR UPDATE SKIP LOCKED;

-- name: ClaimDuePendingReservations :many
SELECT id, store_id, product_id
FROM inventory.reservations
WHERE status = 'PAYMENT_PENDING' AND payment_deadline <= now()
ORDER BY payment_deadline, id
LIMIT @batch_size
FOR UPDATE SKIP LOCKED;

-- name: RepriceReservation :exec
UPDATE inventory.reservations
SET unit_price = $2, price_version = $3
WHERE id = $1;

-- name: LockReservationByID :one
-- Checks active and payment deadlines after acquiring the row lock.
WITH res AS MATERIALIZED (
    SELECT id, user_id, store_id, product_id, qty, unit_price, price_version,
           status, expires_at, payment_deadline, order_id, payment_attempt_id
    FROM inventory.reservations
    WHERE id = $1
    FOR UPDATE
)
SELECT id, user_id, store_id, product_id, qty, unit_price, price_version,
       status, expires_at, payment_deadline, order_id, payment_attempt_id,
       (expires_at <= clock_timestamp())::boolean AS active_overdue,
       (payment_deadline IS NOT NULL AND payment_deadline <= clock_timestamp())::boolean AS payment_overdue
FROM res;

-- name: BindReservation :one
UPDATE inventory.reservations
SET status = 'PAYMENT_PENDING',
    order_id = @order_id,
    payment_attempt_id = @payment_attempt_id,
    payment_deadline = clock_timestamp() + make_interval(secs => @payment_ttl_seconds::double precision),
    updated_at = now()
WHERE id = @id
  AND user_id = @user_id
  AND status = 'ACTIVE'
  AND (order_id IS NULL OR order_id = @order_id)
  AND (payment_attempt_id IS NULL OR payment_attempt_id <> @payment_attempt_id)
RETURNING payment_deadline;

-- name: ReopenReservation :one
-- Restores a payment-pending reservation to ACTIVE with its remaining original
-- TTL and no stock movement. Evaluates expires_at after acquiring the lock.
WITH pending AS MATERIALIZED (
    SELECT h.id AS pending_id, h.expires_at
    FROM inventory.reservations h
    WHERE h.id = @id
      AND h.status = 'PAYMENT_PENDING'
      AND h.order_id = @order_id
      AND h.payment_attempt_id = @payment_attempt_id
    FOR NO KEY UPDATE
)
UPDATE inventory.reservations r
SET status = 'ACTIVE',
    payment_deadline = NULL,
    updated_at = clock_timestamp()
FROM pending
WHERE r.id = pending.pending_id
  AND pending.expires_at > clock_timestamp()
RETURNING r.expires_at;

-- name: CountLiveReservations :one
SELECT count(*)::bigint
FROM inventory.reservations
WHERE status IN ('ACTIVE', 'PAYMENT_PENDING');
