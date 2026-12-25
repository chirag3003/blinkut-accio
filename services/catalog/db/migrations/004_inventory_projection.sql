-- +goose Up
CREATE TABLE catalog.inventory_projection (
    store_id TEXT NOT NULL,
    product_id TEXT NOT NULL,
    available_qty BIGINT NOT NULL CHECK (available_qty >= 0),
    version BIGINT NOT NULL CHECK (version > 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (store_id, product_id)
);

CREATE TABLE catalog.consumer_checkpoints (
    consumer_name TEXT NOT NULL,
    stream_name TEXT NOT NULL,
    last_processed_offset BIGINT NOT NULL CHECK (last_processed_offset >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_name, stream_name)
);

CREATE TABLE catalog.dead_letter_events (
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
DROP TABLE catalog.dead_letter_events;
DROP TABLE catalog.consumer_checkpoints;
DROP TABLE catalog.inventory_projection;
