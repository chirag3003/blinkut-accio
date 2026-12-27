-- Run by restore.sh in a restored database. One line per finding:
-- check|ok, fail or info|detail. Any fail refuses the database.
\pset fieldsep '|'
\pset format unaligned
\pset tuples_only on

-- Roles: the application's own account can use what was restored.
SELECT 'roles', CASE WHEN count(*) = 0 THEN 'ok' ELSE 'fail' END,
    format('%s tables that %s cannot read and write', count(*), :'app_role')
FROM pg_tables
WHERE schemaname IN ('auth', 'inventory', 'checkout', 'catalog', 'notification')
    AND NOT (has_schema_privilege(:'app_role', schemaname, 'USAGE')
        AND has_table_privilege(:'app_role', format('%I.%I', schemaname, tablename), 'SELECT, INSERT, UPDATE, DELETE'));

-- Stock: the three states add up, and agree with the reservations.
WITH held AS (
    SELECT store_id, product_id,
        coalesce(sum(qty) FILTER (WHERE status IN ('ACTIVE', 'PAYMENT_PENDING')), 0) AS reserved,
        coalesce(sum(qty) FILTER (WHERE status = 'CONFIRMED'), 0) AS sold
    FROM inventory.reservations GROUP BY store_id, product_id
), checked AS (
    SELECT s.available + s.reserved + s.sold <> s.total_stocked OR least(s.available, s.reserved, s.sold) < 0
            OR s.reserved <> coalesce(h.reserved, 0) OR s.sold <> coalesce(h.sold, 0) AS broken
    FROM inventory.stocks s LEFT JOIN held h USING (store_id, product_id)
)
SELECT 'stock invariants', CASE WHEN count(*) FILTER (WHERE broken) = 0 THEN 'ok' ELSE 'fail' END,
    format('%s of %s stock rows are inconsistent', count(*) FILTER (WHERE broken), count(*))
FROM checked;

-- Payments: nothing points at a Reservation that is not there. What is still
-- pending is listed, to be reconciled with what happened after the backup.
SELECT 'order reservations', CASE WHEN count(*) = 0 THEN 'ok' ELSE 'fail' END,
    format('%s confirmed or paying orders without a matching Reservation', count(*))
FROM checkout.orders o
LEFT JOIN inventory.reservations r ON r.id = o.reservation_id
WHERE (o.status = 'CONFIRMED' AND r.status IS DISTINCT FROM 'CONFIRMED')
    -- Before its first event an order is provisional: the Reservation that the
    -- Customer named is not checked yet.
    OR (o.status IN ('PROCESSING', 'PENDING') AND o.event_version > 0 AND r.id IS NULL);

SELECT 'pending payments', 'info', format(
    'attempts=%s refunds=%s unfinished_sagas=%s unprocessed_webhooks=%s unsent_events=%s',
    (SELECT count(*) FROM checkout.payment_attempts WHERE payment_status IN ('CREATED', 'PENDING')),
    (SELECT count(*) FROM checkout.payment_attempts WHERE refund_status = 'PENDING'),
    (SELECT count(*) FROM checkout.sagas WHERE status IN ('IN_PROGRESS', 'COMPENSATING', 'STUCK')),
    (SELECT count(*) FROM checkout.webhook_inbox WHERE status = 'RECEIVED'),
    (SELECT count(*) FROM checkout.outbox_events WHERE status <> 'PUBLISHED')
        + (SELECT count(*) FROM inventory.outbox_events WHERE status <> 'PUBLISHED')
        + (SELECT count(*) FROM catalog.outbox_events WHERE status <> 'PUBLISHED'));

SELECT 'pending payment', 'info', format('order %s attempt %s is %s, refund %s', order_id, id, payment_status, refund_status)
FROM checkout.payment_attempts
WHERE payment_status IN ('CREATED', 'PENDING') OR refund_status = 'PENDING'
ORDER BY created_at;

-- Checkpoints: no projection is ahead of the data that it copies.
SELECT 'event checkpoints', CASE WHEN stock + product = 0 THEN 'ok' ELSE 'fail' END,
    format('%s stock and %s product projections are ahead of their source', stock, product)
FROM (SELECT
    (SELECT count(*) FROM catalog.inventory_projection p JOIN inventory.stocks s USING (store_id, product_id)
        WHERE p.version > s.version) AS stock,
    (SELECT count(*) FROM inventory.product_projection p JOIN catalog.products c ON c.id = p.product_id
        WHERE p.version > c.price_version) AS product) ahead;

SELECT 'checkpoint', 'info', format('%s of %s on %s is at offset %s', consumer_name, schema, stream_name, last_processed_offset)
FROM (
    SELECT 'catalog' AS schema, consumer_name, stream_name, last_processed_offset FROM catalog.consumer_checkpoints
    UNION ALL SELECT 'inventory', consumer_name, stream_name, last_processed_offset FROM inventory.consumer_checkpoints
    UNION ALL SELECT 'checkout', consumer_name, stream_name, last_processed_offset FROM checkout.consumer_checkpoints
) c
ORDER BY schema, consumer_name, stream_name;

SELECT 'projection state', 'info', format('%s of %s is %s: recover it after the switch', consumer_name, schema, status)
FROM (
    SELECT 'catalog' AS schema, consumer_name, status FROM catalog.projection_states
    UNION ALL SELECT 'inventory', consumer_name, status FROM inventory.projection_states
) s
WHERE status <> 'READY';
