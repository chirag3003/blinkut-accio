-- name: SchemaExists :one
SELECT EXISTS (
    SELECT 1 FROM information_schema.schemata WHERE schema_name = 'catalog'
);

-- name: EnsureEvaluationStore :exec
INSERT INTO catalog.stores (id, name, latitude, longitude, service_radius_m, is_active, is_evaluation)
VALUES ($1, 'Evaluation Store', 0, 0, 0, TRUE, TRUE)
ON CONFLICT (id) DO NOTHING;

-- name: EnsureEvaluationProduct :execrows
INSERT INTO catalog.products (
    id, name, quantity, unit, mrp, selling_price, price_version, is_flash_sale, is_active, is_evaluation
)
VALUES ($1, 'Evaluation Product', 1, 'unit', 10000, 10000, 1, FALSE, TRUE, TRUE)
ON CONFLICT (id) DO NOTHING;

-- name: GetProduct :one
SELECT
    id,
    name,
    brand,
    image_url,
    quantity::double precision AS quantity,
    unit,
    mrp,
    selling_price,
    price_version,
    is_active,
    is_flash_sale
FROM catalog.products
WHERE id = $1;

-- name: InsertOutboxEvent :exec
INSERT INTO catalog.outbox_events (
    event_id, aggregate_type, aggregate_id, aggregate_version,
    event_type, routing_key, payload
)
VALUES ($1, $2, $3, $4, $5, $6, $7);
