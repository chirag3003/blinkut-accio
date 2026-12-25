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
SELECT selling_price, version, is_active, is_flash_sale
FROM inventory.product_projection
WHERE product_id = $1;

-- name: GetProductName :one
SELECT name
FROM inventory.product_projection
WHERE product_id = $1;

-- name: NeedsAdmission :one
-- Whether a reserve would be a new hold on a flash product. An overdue hold is
-- not reusable, so the customer who has one starts over.
SELECT (EXISTS (
    SELECT 1 FROM inventory.product_projection p
    WHERE p.product_id = @product_id AND p.is_flash_sale
) AND NOT EXISTS (
    SELECT 1 FROM inventory.reservations r
    WHERE r.user_id = @user_id AND r.product_id = @product_id
      AND r.status IN ('ACTIVE', 'PAYMENT_PENDING')
      AND CASE r.status WHEN 'ACTIVE' THEN r.expires_at ELSE r.payment_deadline END > clock_timestamp()
))::boolean;
