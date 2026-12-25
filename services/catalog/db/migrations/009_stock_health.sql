-- +goose Up
-- What every replica needs to tell which stock it can still show (Flow 06
-- §6.22). The newest Inventory heartbeat applied so far:
CREATE TABLE catalog.stock_heartbeat (
    only_row BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (only_row),
    version BIGINT NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    -- More keys may be blocked than the reports named.
    unbounded BOOLEAN NOT NULL
);

-- A key's availability may be shown only at required_version or later, and not
-- while its source reports it blocked. Rows stay as that floor.
CREATE TABLE catalog.stock_markers (
    store_id TEXT NOT NULL,
    product_id TEXT NOT NULL,
    required_version BIGINT NOT NULL CHECK (required_version > 0),
    source_blocked BOOLEAN NOT NULL,
    PRIMARY KEY (store_id, product_id)
);

-- +goose Down
DROP TABLE catalog.stock_markers;
DROP TABLE catalog.stock_heartbeat;
