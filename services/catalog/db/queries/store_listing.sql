-- name: ActiveStoreExists :one
SELECT EXISTS (SELECT 1 FROM catalog.stores WHERE id = $1 AND is_active);

-- name: ListStoreProducts :many
SELECT
    p.id, p.name, p.brand, p.quantity::double precision AS quantity, p.unit,
    p.mrp, p.selling_price, p.price_version, p.category_id, p.image_url,
    p.is_flash_sale, i.available_qty
FROM catalog.inventory_projection AS i
JOIN catalog.stores AS s ON s.id = i.store_id AND s.is_active
JOIN catalog.products AS p ON p.id = i.product_id AND p.is_active
WHERE i.store_id = $1;
