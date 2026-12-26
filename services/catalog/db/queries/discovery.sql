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
