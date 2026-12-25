-- +goose Up
-- The heartbeat's version sequence. The row also lets only one replica write
-- each beat.
CREATE TABLE inventory.heartbeat (
    only_row BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (only_row),
    version BIGINT NOT NULL,
    emitted_at TIMESTAMPTZ NOT NULL
);
INSERT INTO inventory.heartbeat (version, emitted_at) VALUES (0, '-infinity');

-- +goose Down
DROP TABLE inventory.heartbeat;
