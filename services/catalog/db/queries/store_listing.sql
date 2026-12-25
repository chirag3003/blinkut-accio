-- name: ListActiveProducts :many
SELECT
    id, name, description, brand, quantity::double precision AS quantity, unit,
    mrp, selling_price, price_version, category_id, image_url, is_flash_sale
FROM catalog.products
WHERE is_active;

-- name: ListActiveCategories :many
SELECT id, name, image_url FROM catalog.categories WHERE is_active;

-- name: StoreStock :many
-- One statement, so the store's state and rows are one snapshot. No row means
-- no such store; a NULL product_id means the store sells nothing yet.
SELECT s.is_active, i.product_id, i.available_qty, i.version
FROM catalog.stores AS s
LEFT JOIN catalog.inventory_projection AS i ON i.store_id = s.id
WHERE s.id = $1;
