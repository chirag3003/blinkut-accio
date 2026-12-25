-- name: GetProjectionState :one
SELECT status, generation, required_heartbeat FROM catalog.projection_states
WHERE consumer_name = $1;

-- name: StockGeneration :one
SELECT COALESCE(max(generation), 0)::bigint FROM catalog.projection_states
WHERE consumer_name = $1;

-- name: LockStockProjection :exec
-- Keeps a dead-letter replay from writing between the delete and the insert.
LOCK TABLE catalog.inventory_projection IN SHARE ROW EXCLUSIVE MODE;

-- name: ListProjectedStock :many
SELECT store_id, product_id FROM catalog.inventory_projection;

-- name: ClearStockProjection :exec
DELETE FROM catalog.inventory_projection;

-- name: InsertStockProjection :copyfrom
INSERT INTO catalog.inventory_projection (store_id, product_id, available_qty, version)
VALUES ($1, $2, $3, $4);

-- name: RequireLaterHeartbeat :exec
UPDATE catalog.projection_states
SET required_heartbeat = 1 + GREATEST(sqlc.arg(seen)::bigint,
    COALESCE((SELECT version FROM catalog.stock_heartbeat), 0))
WHERE consumer_name = $1;
