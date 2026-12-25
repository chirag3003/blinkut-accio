-- +goose Up
CREATE TABLE checkout.consumer_checkpoints (
    consumer_name TEXT NOT NULL,
    stream_name TEXT NOT NULL,
    last_processed_offset BIGINT NOT NULL CHECK (last_processed_offset >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_name, stream_name)
);

-- The reservation outcomes Checkout has handled: redeliveries are recognized by
-- event ID, and an order that becomes retryable later finds that its
-- reservation is already gone.
CREATE TABLE checkout.reservation_ends (
    event_id UUID PRIMARY KEY,
    reservation_id UUID NOT NULL,
    event_type TEXT NOT NULL CHECK (event_type IN ('ReservationExpired', 'ReservationReleased')),
    consumed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_checkout_reservation_ends_reservation ON checkout.reservation_ends (reservation_id);

CREATE TABLE checkout.dead_letter_events (
    id UUID PRIMARY KEY,
    consumer_name TEXT NOT NULL,
    stream_name TEXT NOT NULL,
    stream_offset BIGINT NOT NULL CHECK (stream_offset >= 0),
    event_id UUID,
    event_type TEXT,
    raw_payload BYTEA NOT NULL,
    error_reason TEXT NOT NULL,
    retry_count INTEGER NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
    status TEXT NOT NULL DEFAULT 'DEAD_LETTER',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    replayed_at TIMESTAMPTZ,
    UNIQUE (consumer_name, stream_name, stream_offset)
);

-- +goose Down
DROP TABLE checkout.dead_letter_events;
DROP TABLE checkout.reservation_ends;
DROP TABLE checkout.consumer_checkpoints;
