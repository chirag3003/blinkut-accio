-- +goose Up
-- Whether the stock projection can be trusted (Flow 03 §3.15). No row means
-- READY. Any other status pauses its projector and makes all stock UNKNOWN on
-- every replica, until a rebuild or recovery has replaced the projection.
CREATE TABLE catalog.projection_states (
    consumer_name TEXT NOT NULL,
    stream_name TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('READY', 'REBUILDING', 'HISTORY_LOST')),
    -- Grows with every replacement. Cached stock of an older one is not shown.
    generation BIGINT NOT NULL DEFAULT 0,
    -- Stock stays UNKNOWN until a heartbeat of this version arrived: it follows
    -- everything that the replacement still had to catch up with.
    required_heartbeat BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_name, stream_name)
);

-- Copies of the products for Inventory's recovery, one consistent state each.
CREATE TABLE catalog.snapshots (
    id UUID PRIMARY KEY,
    expires_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE catalog.snapshot_items (
    snapshot_id UUID NOT NULL REFERENCES catalog.snapshots (id) ON DELETE CASCADE,
    position BIGINT NOT NULL,
    item JSONB NOT NULL,
    PRIMARY KEY (snapshot_id, position)
);

-- +goose Down
DROP TABLE catalog.snapshot_items;
DROP TABLE catalog.snapshots;
DROP TABLE catalog.projection_states;
