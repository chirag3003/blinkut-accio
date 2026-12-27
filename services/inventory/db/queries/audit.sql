-- Read by the audit command, all in one read-only snapshot.

-- name: AuditTime :one
SELECT clock_timestamp()::timestamptz AS taken_at;

-- name: AuditStocks :many
-- The stock rows of the given pairs and the units their reservations hold.
SELECT s.store_id, s.product_id, s.total_stocked, s.available, s.reserved, s.sold, s.version,
    COALESCE(SUM(r.qty) FILTER (WHERE r.status IN ('ACTIVE', 'PAYMENT_PENDING')), 0)::bigint AS live_units,
    COALESCE(SUM(r.qty) FILTER (WHERE r.status = 'CONFIRMED'), 0)::bigint AS confirmed_units
FROM inventory.stocks s
LEFT JOIN inventory.reservations r USING (store_id, product_id)
WHERE (s.store_id, s.product_id) IN (SELECT unnest(@store_ids::text[]), unnest(@product_ids::text[]))
GROUP BY s.store_id, s.product_id;

-- name: AuditReservations :many
SELECT id, user_id, store_id, product_id, qty, status, created_at, expires_at, order_id
FROM inventory.reservations
WHERE (store_id, product_id) IN (SELECT unnest(@store_ids::text[]), unnest(@product_ids::text[]))
ORDER BY created_at, id;
