-- +goose Up
-- Preserve prior failures when a dead letter is replayed.
ALTER TABLE catalog.outbox_events ADD COLUMN replay_history JSONB NOT NULL DEFAULT '[]';
ALTER TABLE catalog.dead_letter_events ADD COLUMN replay_history JSONB NOT NULL DEFAULT '[]';

-- +goose Down
ALTER TABLE catalog.dead_letter_events DROP COLUMN replay_history;
ALTER TABLE catalog.outbox_events DROP COLUMN replay_history;
