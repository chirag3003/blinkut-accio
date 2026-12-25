-- +goose Up
-- Whether the product projection can be trusted (Flow 06 §6.12). No row means
-- READY. Any other status pauses its projector on every replica, until a
-- recovery has replaced the projection.
CREATE TABLE inventory.projection_states (
    consumer_name TEXT NOT NULL,
    stream_name TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('READY', 'REBUILDING', 'HISTORY_LOST')),
    generation BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_name, stream_name)
);

-- Copies of the stock for Catalog's recovery, one consistent state each.
CREATE TABLE inventory.snapshots (
    id UUID PRIMARY KEY,
    expires_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE inventory.snapshot_items (
    snapshot_id UUID NOT NULL REFERENCES inventory.snapshots (id) ON DELETE CASCADE,
    position BIGINT NOT NULL,
    item JSONB NOT NULL,
    PRIMARY KEY (snapshot_id, position)
);

-- +goose Down
DROP TABLE inventory.snapshot_items;
DROP TABLE inventory.snapshots;
DROP TABLE inventory.projection_states;
