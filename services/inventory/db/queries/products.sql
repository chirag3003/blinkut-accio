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

-- name: GetReservationPrice :one
SELECT selling_price, version, is_active
FROM inventory.product_projection
WHERE product_id = $1;

-- name: GetProductName :one
SELECT name
FROM inventory.product_projection
WHERE product_id = $1;
