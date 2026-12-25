-- name: UpsertStockProjection :execrows
INSERT INTO catalog.inventory_projection AS p (store_id, product_id, available_qty, version)
VALUES ($1, $2, $3, $4)
ON CONFLICT (store_id, product_id) DO UPDATE
SET available_qty = EXCLUDED.available_qty,
    version = EXCLUDED.version,
    updated_at = now()
WHERE p.version < EXCLUDED.version;

-- name: QuarantineStockDelivery :exec
INSERT INTO catalog.dead_letter_events (
    id, consumer_name, stream_name, stream_offset, event_id, event_type, raw_payload, error_reason
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
ON CONFLICT (consumer_name, stream_name, stream_offset) DO NOTHING;
