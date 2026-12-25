-- name: InsertSeedProduct :execrows
INSERT INTO catalog.products (
    id, category_id, name, description, brand, quantity, unit,
    mrp, selling_price, price_version, image_url, is_flash_sale, is_active, is_evaluation
)
VALUES ($1, $2, $3, $4, $5, @quantity::double precision, $6, $7, $8, 1, $9, $10, TRUE, FALSE)
ON CONFLICT (id) DO NOTHING;

-- name: LockProduct :one
SELECT id, category_id, name, description, brand, quantity::double precision AS quantity, unit,
    mrp, selling_price, price_version, image_url, is_flash_sale, is_active
FROM catalog.products
WHERE id = $1
FOR UPDATE;

-- name: UpdateProduct :exec
UPDATE catalog.products
SET name = $2, description = $3, brand = $4, image_url = $5,
    quantity = @quantity::double precision, unit = $6,
    mrp = $7, selling_price = $8, price_version = $9,
    is_flash_sale = $10, is_active = $11, updated_at = now()
WHERE id = $1;
