-- name: InsertOutboxEvent :exec
INSERT INTO inventory.outbox_events (
    event_id, aggregate_type, aggregate_id, aggregate_version,
    event_type, routing_key, payload
)
VALUES ($1, $2, $3, $4, $5, $6, $7);

-- name: InsertOutboxEvents :copyfrom
INSERT INTO inventory.outbox_events (event_id, aggregate_type, aggregate_id, aggregate_version, event_type, routing_key, payload)
VALUES ($1, $2, $3, $4, $5, $6, $7);
