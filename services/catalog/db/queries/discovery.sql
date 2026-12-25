-- name: ListLocalities :many
SELECT id, name, city, latitude, longitude
FROM catalog.localities
ORDER BY name, id;

-- name: ReadStoreIndexRevision :one
SELECT revision FROM catalog.store_index_revision WHERE singleton;

-- name: AdvanceStoreIndexRevision :exec
UPDATE catalog.store_index_revision SET revision = revision + 1 WHERE singleton;

-- name: ListIndexedStores :many
SELECT id, latitude, longitude, service_radius_m, is_active
FROM catalog.stores
WHERE NOT is_evaluation
ORDER BY id;

-- name: ListNearbyProducts :many
-- A marker without a projection row is a stuck key Inventory sells: version 0.
SELECT
    p.id, p.name, p.brand, p.quantity::double precision AS quantity, p.unit,
    p.mrp, p.selling_price, p.price_version, p.category_id, p.image_url,
    p.is_flash_sale, i.available_qty, i.version, i.store_id
FROM unnest(sqlc.arg(store_ids)::text[]) WITH ORDINALITY AS nearest(store_id, distance_rank)
JOIN (
    SELECT store_id, product_id, available_qty, version FROM catalog.inventory_projection
    UNION ALL
    SELECT m.store_id, m.product_id, 0, 0 FROM catalog.stock_markers AS m
    WHERE NOT EXISTS (
        SELECT 1 FROM catalog.inventory_projection AS projected
        WHERE projected.store_id = m.store_id AND projected.product_id = m.product_id)
) AS i ON i.store_id = nearest.store_id
JOIN catalog.products AS p ON p.id = i.product_id AND p.is_active
ORDER BY nearest.distance_rank;
