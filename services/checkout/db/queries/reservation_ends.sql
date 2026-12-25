-- name: RecordReservationEnd :execrows
INSERT INTO checkout.reservation_ends (event_id, reservation_id, event_type)
VALUES ($1, $2, $3)
ON CONFLICT (event_id) DO NOTHING;

-- name: GetReservationEnd :one
SELECT event_type FROM checkout.reservation_ends
WHERE reservation_id = $1
LIMIT 1;

-- name: CloseRetryableOrder :one
UPDATE checkout.orders
SET status = @status, event_version = event_version + 1, updated_at = clock_timestamp()
WHERE id = @id AND status = 'PAYMENT_FAILED'
RETURNING *;
