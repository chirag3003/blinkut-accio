-- +goose Up
ALTER TABLE checkout.outbox_events ADD COLUMN replay_history JSONB NOT NULL DEFAULT '[]';
ALTER TABLE checkout.dead_letter_events ADD COLUMN replay_history JSONB NOT NULL DEFAULT '[]';
ALTER TABLE checkout.mock_webhook_deliveries ADD COLUMN replay_history JSONB NOT NULL DEFAULT '[]';
ALTER TABLE checkout.webhook_inbox ADD COLUMN replay_history JSONB NOT NULL DEFAULT '[]';

-- +goose Down
ALTER TABLE checkout.webhook_inbox DROP COLUMN replay_history;
ALTER TABLE checkout.mock_webhook_deliveries DROP COLUMN replay_history;
ALTER TABLE checkout.dead_letter_events DROP COLUMN replay_history;
ALTER TABLE checkout.outbox_events DROP COLUMN replay_history;
