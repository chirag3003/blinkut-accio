-- name: ReceiveWebhook :exec
INSERT INTO checkout.webhook_inbox (
    event_id, event_type, order_id, payment_attempt_id, payment_id, payload, correlation_id
) VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (event_id) DO NOTHING;
