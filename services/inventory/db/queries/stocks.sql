-- name: SellReservedStock :one
UPDATE inventory.stocks
SET reserved = reserved - @qty, sold = sold + @qty,
    version = version + 1, updated_at = clock_timestamp()
WHERE store_id = @store_id AND product_id = @product_id AND reserved >= @qty AND @qty > 0
RETURNING available, version;

-- NO KEY: reservation inserts hold a foreign key share lock on this row, and
-- waiting for those would deadlock with the debit that follows them.
-- name: GetStockForUpdate :one
SELECT store_id, product_id, total_stocked, available, reserved, sold, version
FROM inventory.stocks
WHERE store_id = $1 AND product_id = $2
FOR NO KEY UPDATE;

-- name: InsertInitialStock :one
INSERT INTO inventory.stocks (store_id, product_id, total_stocked, available, reserved, sold, version)
VALUES ($1, $2, $3, $3, 0, 0, 1)
ON CONFLICT (store_id, product_id) DO NOTHING
RETURNING store_id, product_id, total_stocked, available, reserved, sold, version;

-- name: SetResetStock :exec
UPDATE inventory.stocks
SET total_stocked = $3,
    available = $4,
    reserved = 0,
    version = $5,
    updated_at = now()
WHERE store_id = $1 AND product_id = $2;

-- name: ReturnStock :one
-- Returns units from a reservation that is already locked by the caller.
UPDATE inventory.stocks
SET available = available + @qty,
    reserved = reserved - @qty,
    version = version + 1,
    updated_at = clock_timestamp()
WHERE store_id = @store_id AND product_id = @product_id
RETURNING available, version;

-- name: ReserveStock :one
-- The only decision on whether a hold fits. No row means insufficient stock.
UPDATE inventory.stocks
SET available = available - @qty,
    reserved = reserved + @qty,
    version = version + 1,
    updated_at = clock_timestamp()
WHERE store_id = @store_id AND product_id = @product_id
  AND @qty > 0 AND available >= @qty
RETURNING available, version;

-- name: Restock :one
-- Adds units to an existing stock row. The restock command is the only
-- additive path besides seeding.
UPDATE inventory.stocks
SET total_stocked = total_stocked + @qty,
    available = available + @qty,
    version = version + 1,
    updated_at = clock_timestamp()
WHERE store_id = @store_id AND product_id = @product_id AND @qty > 0
RETURNING available, version;

-- name: ExistingStocks :many
SELECT store_id, product_id FROM inventory.stocks
WHERE store_id = ANY(@store_ids::text[]);

-- name: InsertSeedStocks :copyfrom
INSERT INTO inventory.stocks (store_id, product_id, total_stocked, available, reserved, sold, version)
VALUES ($1, $2, $3, $4, $5, $6, $7);

-- name: LockStocksForMove :many
-- Locks in key order, byte-wise like the sweeper's sort.
SELECT store_id, available
FROM inventory.stocks
WHERE product_id = @product_id AND store_id = ANY(@store_ids::text[])
ORDER BY store_id COLLATE "C"
FOR NO KEY UPDATE;

-- name: ListStockInvariantViolations :many
-- One statement, so stocks and live reservations come from the same snapshot.
WITH live AS (
    SELECT store_id, product_id, COALESCE(SUM(qty), 0)::bigint AS live_qty
    FROM inventory.reservations
    WHERE status IN ('ACTIVE', 'PAYMENT_PENDING')
    GROUP BY store_id, product_id
)
SELECT s.store_id, s.product_id, s.total_stocked, s.available, s.reserved, s.sold,
       COALESCE(l.live_qty, 0)::bigint AS live_qty
FROM inventory.stocks s
LEFT JOIN live l USING (store_id, product_id)
WHERE s.available < 0
   OR s.reserved < 0
   OR s.sold < 0
   OR s.available + s.reserved + s.sold <> s.total_stocked
   OR s.reserved <> COALESCE(l.live_qty, 0);
