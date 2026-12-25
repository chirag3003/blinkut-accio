-- +goose Up
ALTER TABLE notification.dead_letter_events ADD COLUMN replay_history JSONB NOT NULL DEFAULT '[]';
ALTER TABLE notification.deliveries ADD COLUMN replay_history JSONB NOT NULL DEFAULT '[]';

-- +goose Down
ALTER TABLE notification.deliveries DROP COLUMN replay_history;
ALTER TABLE notification.dead_letter_events DROP COLUMN replay_history;
