-- +goose Up
-- Monitoring counts these on every check; the tables keep all their rows.
CREATE INDEX webhook_inbox_dead ON checkout.webhook_inbox (received_at)
    WHERE status = 'DEAD_LETTER';
CREATE INDEX mock_webhook_dead ON checkout.mock_webhook_deliveries (scheduled_at)
    WHERE status = 'DEAD_LETTER';

-- +goose Down
DROP INDEX checkout.mock_webhook_dead;
DROP INDEX checkout.webhook_inbox_dead;
