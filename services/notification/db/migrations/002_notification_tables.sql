-- +goose Up
CREATE TABLE notification.deliveries (
    id UUID PRIMARY KEY,
    event_id UUID NOT NULL,
    user_id UUID NOT NULL,
    channel TEXT NOT NULL,
    order_id UUID NOT NULL,
    aggregate_version BIGINT NOT NULL CHECK (aggregate_version >= 1),
    payment_attempt_id UUID,
    refund_id TEXT,
    notification_type TEXT NOT NULL CHECK (notification_type IN (
        'OrderConfirmed', 'PaymentFailed', 'OrderExpired',
        'OrderCancelled', 'RefundInitiated', 'RefundCompleted'
    )),
    payload JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN (
        'PENDING', 'PROCESSING', 'DELIVERED', 'FAILED', 'SUPERSEDED', 'DEAD_LETTER'
    )),
    attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    next_retry_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    lease_owner UUID,
    lease_expires_at TIMESTAMPTZ,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    delivered_at TIMESTAMPTZ,
    superseded_at TIMESTAMPTZ,
    UNIQUE (event_id, user_id, channel)
);

CREATE INDEX idx_notification_deliveries_due
    ON notification.deliveries (next_retry_at, id)
    WHERE status IN ('PENDING', 'FAILED');

CREATE INDEX idx_notification_deliveries_processing
    ON notification.deliveries (lease_expires_at, id)
    WHERE status = 'PROCESSING';

CREATE INDEX idx_notification_deliveries_order
    ON notification.deliveries (order_id, aggregate_version);

CREATE INDEX idx_notification_deliveries_dead_letter
    ON notification.deliveries (created_at, id)
    WHERE status = 'DEAD_LETTER';

CREATE TABLE notification.mock_deliveries (
    notification_id UUID PRIMARY KEY REFERENCES notification.deliveries(id) ON DELETE CASCADE,
    user_id UUID NOT NULL,
    channel TEXT NOT NULL,
    notification_type TEXT NOT NULL,
    message TEXT NOT NULL,
    provider_message_id UUID NOT NULL,
    delivered_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE notification.dead_letter_events (
    id UUID PRIMARY KEY,
    event_id UUID,
    event_type TEXT,
    consumer_name TEXT NOT NULL,
    stream_name TEXT,
    stream_offset BIGINT,
    raw_payload BYTEA NOT NULL,
    error_reason TEXT NOT NULL,
    retry_count INTEGER NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
    status TEXT NOT NULL DEFAULT 'QUARANTINED' CHECK (status IN ('QUARANTINED', 'REPLAYING', 'REPLAYED')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    replayed_at TIMESTAMPTZ
);

CREATE INDEX idx_notification_dead_letter_events_status
    ON notification.dead_letter_events (status, created_at, id);

-- +goose Down
DROP TABLE notification.dead_letter_events;
DROP TABLE notification.mock_deliveries;
DROP TABLE notification.deliveries;
