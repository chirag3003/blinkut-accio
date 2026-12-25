-- +goose Up
ALTER TABLE inventory.outbox_events ADD COLUMN replay_history JSONB NOT NULL DEFAULT '[]';
ALTER TABLE inventory.dead_letter_events ADD COLUMN replay_history JSONB NOT NULL DEFAULT '[]';

-- +goose Down
ALTER TABLE inventory.dead_letter_events DROP COLUMN replay_history;
ALTER TABLE inventory.outbox_events DROP COLUMN replay_history;
