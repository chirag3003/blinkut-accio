-- name: InsertProvisionalOrder :exec
INSERT INTO checkout.orders (
    id, user_id, reservation_id, status, current_attempt_id, event_version
)
VALUES (@id, @user_id, @reservation_id, 'PROCESSING', @attempt_id, 0);

-- name: LockOrderByID :one
SELECT id, user_id, reservation_id, status, current_attempt_id, fulfilling_attempt_id,
       store_id, product_id, product_name, qty, unit_price, price_version, amount,
       currency, reservation_expires_at, event_version, created_at, updated_at, confirmed_at
FROM checkout.orders
WHERE id = $1
FOR UPDATE;

-- name: LockOrderByReservation :one
SELECT id, user_id, reservation_id, status, current_attempt_id, fulfilling_attempt_id,
       store_id, product_id, product_name, qty, unit_price, price_version, amount,
       currency, reservation_expires_at, event_version, created_at, updated_at, confirmed_at
FROM checkout.orders
WHERE reservation_id = $1
FOR UPDATE;

-- name: SaveOrderSnapshotOnFirstBind :one
UPDATE checkout.orders
SET store_id = @store_id,
    product_id = @product_id,
    product_name = @product_name,
    qty = @qty,
    unit_price = @unit_price,
    price_version = @price_version,
    amount = @amount,
    currency = @currency,
    reservation_expires_at = @reservation_expires_at,
    event_version = event_version + 1,
    updated_at = now()
WHERE id = @id
  AND status = 'PROCESSING'
  AND event_version = 0
RETURNING event_version;

-- name: UpdateOrderSnapshot :execrows
UPDATE checkout.orders
SET store_id = @store_id,
    product_id = @product_id,
    product_name = @product_name,
    qty = @qty,
    unit_price = @unit_price,
    price_version = @price_version,
    amount = @amount,
    currency = @currency,
    reservation_expires_at = @reservation_expires_at,
    updated_at = now()
WHERE id = @id
  AND status = 'PROCESSING'
  AND event_version >= 1;

-- name: TransitionOrderToPending :execrows
UPDATE checkout.orders
SET status = 'PENDING',
    updated_at = now()
WHERE id = @id
  AND status = 'PROCESSING'
  AND current_attempt_id = @attempt_id;

-- name: DeleteProvisionalOrder :execrows
DELETE FROM checkout.orders
WHERE id = @id
  AND status = 'PROCESSING'
  AND event_version = 0;

-- name: GetOrderForCustomer :one
SELECT o.id, o.status, o.reservation_id, o.store_id, o.product_id,
       o.qty, o.unit_price, o.amount, o.currency,
       o.created_at, o.confirmed_at,
       a.payment_status, a.refund_status
FROM checkout.orders o
JOIN checkout.payment_attempts a
  ON a.id = COALESCE(o.fulfilling_attempt_id, o.current_attempt_id)
WHERE o.id = $1 AND o.user_id = $2;

-- name: ConfirmOrder :one
UPDATE checkout.orders
SET status = 'CONFIRMED', fulfilling_attempt_id = @attempt_id, confirmed_at = clock_timestamp(),
    event_version = event_version + 1, updated_at = clock_timestamp()
WHERE id = @id AND status = 'PENDING' AND current_attempt_id = @attempt_id
RETURNING *;
