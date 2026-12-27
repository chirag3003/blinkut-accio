-- Read by the audit command, all in one read-only snapshot.

-- name: AuditTime :one
SELECT clock_timestamp()::timestamptz AS taken_at;

-- name: AuditOrders :many
-- The orders of the given reservations, and any other order of the given pairs.
SELECT id, user_id, reservation_id, status, current_attempt_id, fulfilling_attempt_id,
    store_id, product_id, qty, amount, created_at, confirmed_at
FROM checkout.orders
WHERE reservation_id = ANY(@reservation_ids::uuid[])
    OR (store_id, product_id) IN (SELECT unnest(@store_ids::text[]), unnest(@product_ids::text[]))
ORDER BY created_at, id;

-- name: AuditAttempts :many
SELECT id, order_id, reservation_id, attempt_number, provider_payment_id, payment_status, refund_status,
    amount, payment_deadline, created_at
FROM checkout.payment_attempts
WHERE order_id = ANY(@order_ids::uuid[])
ORDER BY order_id, attempt_number;

-- name: AuditPayments :many
-- What the mock provider holds. A SUCCEEDED payment is a capture.
SELECT payment_id, payment_attempt_id, order_id, amount, scenario, status, created_at, resolves_at
FROM checkout.mock_payments
WHERE order_id = ANY(@order_ids::uuid[])
ORDER BY created_at, payment_id;

-- name: AuditRefunds :many
SELECT r.refund_id, r.payment_id, r.amount, r.status
FROM checkout.mock_refunds r
JOIN checkout.mock_payments p USING (payment_id)
WHERE p.order_id = ANY(@order_ids::uuid[])
ORDER BY r.created_at, r.refund_id;

-- name: AuditInbox :many
SELECT event_id, event_type, order_id, payment_attempt_id, payment_id, status
FROM checkout.webhook_inbox
WHERE order_id = ANY(@order_ids::text[])
ORDER BY received_at, event_id;

-- name: AuditEvents :many
-- The business events of those orders, as long as the outbox keeps them.
SELECT (payload->'data'->>'order_id')::text AS order_id, event_type
FROM checkout.outbox_events
WHERE payload->'data'->>'order_id' = ANY(@order_ids::text[])
ORDER BY created_at, event_id;
