-- name: UpsertStockProjection :execrows
INSERT INTO catalog.inventory_projection AS p (store_id, product_id, available_qty, version)
VALUES ($1, $2, $3, $4)
ON CONFLICT (store_id, product_id) DO UPDATE
SET available_qty = EXCLUDED.available_qty,
    version = EXCLUDED.version,
    updated_at = now()
WHERE p.version < EXCLUDED.version;
