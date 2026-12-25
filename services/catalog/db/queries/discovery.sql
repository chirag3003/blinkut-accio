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
SELECT
    p.id, p.name, p.brand, p.quantity::double precision AS quantity, p.unit,
    p.mrp, p.selling_price, p.price_version, p.category_id, p.image_url,
    p.is_flash_sale, i.available_qty, i.store_id
FROM unnest(sqlc.arg(store_ids)::text[]) WITH ORDINALITY AS nearest(store_id, distance_rank)
JOIN catalog.inventory_projection AS i ON i.store_id = nearest.store_id
JOIN catalog.products AS p ON p.id = i.product_id AND p.is_active
ORDER BY nearest.distance_rank;
