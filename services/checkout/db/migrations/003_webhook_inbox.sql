-- +goose Up
CREATE TABLE checkout.webhook_inbox (
    event_id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    order_id TEXT NOT NULL,
    payment_attempt_id TEXT NOT NULL,
    payment_id TEXT NOT NULL,
    payload BYTEA NOT NULL,
    correlation_id TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'RECEIVED' CHECK (status IN ('RECEIVED', 'PROCESSED', 'DEAD_LETTER')),
    attempt_count INTEGER NOT NULL DEFAULT 0,
    next_retry_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    lease_owner UUID,
    lease_expires_at TIMESTAMPTZ,
    last_error TEXT,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    processed_at TIMESTAMPTZ
);
CREATE INDEX webhook_inbox_due ON checkout.webhook_inbox (next_retry_at, event_id)
    WHERE status = 'RECEIVED';

ALTER TABLE checkout.sagas ADD COLUMN correlation_id TEXT;

-- +goose Down
ALTER TABLE checkout.sagas DROP COLUMN correlation_id;
DROP TABLE checkout.webhook_inbox;
