-- +goose Up
CREATE TABLE inventory.idempotency_keys (
    user_id UUID NOT NULL,
    operation TEXT NOT NULL,
    key TEXT NOT NULL,
    fingerprint BYTEA NOT NULL,
    response JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (user_id, operation, key)
);

CREATE INDEX idx_inventory_idempotency_keys_expiry ON inventory.idempotency_keys (expires_at);

-- +goose Down
DROP TABLE inventory.idempotency_keys;
