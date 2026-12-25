-- +goose Up
-- The mock provider's refunds: one per payment, found again by its key.
CREATE TABLE checkout.mock_refunds (
    refund_id TEXT PRIMARY KEY,
    refund_key TEXT NOT NULL UNIQUE,
    payment_id TEXT NOT NULL UNIQUE REFERENCES checkout.mock_payments(payment_id),
    amount BIGINT NOT NULL CHECK (amount >= 0),
    status TEXT NOT NULL CHECK (status IN ('PENDING', 'SUCCEEDED', 'FAILED')),
    tries INTEGER NOT NULL DEFAULT 1,
    resolves_at TIMESTAMPTZ,
    correlation_id TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX mock_refunds_due ON checkout.mock_refunds (resolves_at, refund_id)
    WHERE status = 'PENDING' AND resolves_at IS NOT NULL;

ALTER TABLE checkout.payment_attempts ADD CONSTRAINT refund_needs_capture
    CHECK (refund_status = 'NONE' OR payment_status = 'SUCCEEDED');

-- Timed out payments, which the provider may still capture.
CREATE INDEX idx_checkout_sagas_timed_out ON checkout.sagas (next_retry_at, id)
    WHERE status = 'FAILED';

-- +goose Down
DROP INDEX checkout.idx_checkout_sagas_timed_out;
ALTER TABLE checkout.payment_attempts DROP CONSTRAINT refund_needs_capture;
DROP TABLE checkout.mock_refunds;
