-- +goose Up
-- The seed command advances this in the same transaction as its store writes.
CREATE TABLE catalog.store_index_revision (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    revision BIGINT NOT NULL DEFAULT 0
);
INSERT INTO catalog.store_index_revision DEFAULT VALUES;

-- +goose Down
DROP TABLE catalog.store_index_revision;
