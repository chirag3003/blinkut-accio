-- name: SchemaExists :one
SELECT EXISTS (
    SELECT 1 FROM information_schema.schemata WHERE schema_name = 'inventory'
);

-- name: UpsertProductProjection :exec
INSERT INTO inventory.product_projection (
    product_id, name, brand, image_url, quantity, unit,
    selling_price, is_active, is_flash_sale, version, updated_at
)
VALUES (@product_id, @name, @brand, @image_url, @quantity::double precision, @unit, @selling_price, @is_active, @is_flash_sale, @version, now())
ON CONFLICT (product_id) DO UPDATE
SET name = EXCLUDED.name,
    brand = EXCLUDED.brand,
    image_url = EXCLUDED.image_url,
    quantity = EXCLUDED.quantity,
    unit = EXCLUDED.unit,
    selling_price = EXCLUDED.selling_price,
    is_active = EXCLUDED.is_active,
    is_flash_sale = EXCLUDED.is_flash_sale,
    version = EXCLUDED.version,
    updated_at = EXCLUDED.updated_at
WHERE inventory.product_projection.version < EXCLUDED.version;

-- name: GetStockForUpdate :one
SELECT store_id, product_id, total_stocked, available, reserved, sold, version
FROM inventory.stocks
WHERE store_id = $1 AND product_id = $2
FOR UPDATE;

-- name: InsertInitialStock :one
INSERT INTO inventory.stocks (store_id, product_id, total_stocked, available, reserved, sold, version)
VALUES ($1, $2, $3, $3, 0, 0, 1)
ON CONFLICT (store_id, product_id) DO NOTHING
RETURNING store_id, product_id, total_stocked, available, reserved, sold, version;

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

-- name: SetResetStock :exec
UPDATE inventory.stocks
SET total_stocked = $3,
    available = $4,
    reserved = 0,
    version = $5,
    updated_at = now()
WHERE store_id = $1 AND product_id = $2;

-- name: InsertOutboxEvent :exec
INSERT INTO inventory.outbox_events (
    event_id, aggregate_type, aggregate_id, aggregate_version,
    event_type, routing_key, payload
)
VALUES ($1, $2, $3, $4, $5, $6, $7);
