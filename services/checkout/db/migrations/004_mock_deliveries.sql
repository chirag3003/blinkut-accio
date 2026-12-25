-- +goose Up
ALTER TABLE checkout.mock_payments ADD COLUMN resolves_at TIMESTAMPTZ;
CREATE INDEX mock_payments_due ON checkout.mock_payments (resolves_at, payment_id)
    WHERE status = 'PENDING' AND resolves_at IS NOT NULL;

-- Multiple deliveries of a deliberately duplicated event share its event_id.
CREATE TABLE checkout.mock_webhook_deliveries (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    event_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    payment_id TEXT NOT NULL REFERENCES checkout.mock_payments(payment_id),
    payload BYTEA NOT NULL,
    correlation_id TEXT NOT NULL,
    scheduled_at TIMESTAMPTZ NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'DELIVERED', 'DEAD_LETTER')),
    attempt_count INTEGER NOT NULL DEFAULT 0,
    next_retry_at TIMESTAMPTZ NOT NULL,
    lease_owner UUID,
    lease_expires_at TIMESTAMPTZ,
    last_error TEXT,
    delivered_at TIMESTAMPTZ
);
CREATE INDEX mock_webhook_due ON checkout.mock_webhook_deliveries (next_retry_at, id)
    WHERE status = 'PENDING';

-- +goose Down
DROP TABLE checkout.mock_webhook_deliveries;
DROP INDEX checkout.mock_payments_due;
ALTER TABLE checkout.mock_payments DROP COLUMN resolves_at;
