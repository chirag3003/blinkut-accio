-- +goose Up
-- The relay walks unpublished events by aggregate. In this column order the
-- unique constraint's index cannot serve that walk, so the planner never picks
-- it and reads through a day of published rows.
DROP INDEX checkout.idx_checkout_outbox_unpublished;
CREATE INDEX idx_checkout_outbox_unpublished ON checkout.outbox_events (aggregate_id, aggregate_type, aggregate_version) WHERE status != 'PUBLISHED';

-- +goose Down
DROP INDEX checkout.idx_checkout_outbox_unpublished;
CREATE INDEX idx_checkout_outbox_unpublished ON checkout.outbox_events (aggregate_type, aggregate_id, aggregate_version) WHERE status != 'PUBLISHED';
