-- +goose Up
CREATE TABLE inventory.product_projection (
    product_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    brand TEXT,
    image_url TEXT,
    quantity NUMERIC NOT NULL CHECK (quantity > 0),
    unit TEXT NOT NULL,
    selling_price BIGINT NOT NULL CHECK (selling_price >= 0),
    is_active BOOLEAN NOT NULL,
    is_flash_sale BOOLEAN NOT NULL,
    version BIGINT NOT NULL CHECK (version >= 1),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE inventory.stocks (
    store_id TEXT NOT NULL,
    product_id TEXT NOT NULL,
    total_stocked BIGINT NOT NULL CHECK (total_stocked >= 0),
    available BIGINT NOT NULL CHECK (available >= 0),
    reserved BIGINT NOT NULL CHECK (reserved >= 0),
    sold BIGINT NOT NULL CHECK (sold >= 0),
    version BIGINT NOT NULL CHECK (version >= 1),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (store_id, product_id),
    CHECK (available + reserved + sold = total_stocked)
);

CREATE TABLE inventory.reservations (
    id UUID PRIMARY KEY,
    user_id UUID NOT NULL,
    store_id TEXT NOT NULL,
    product_id TEXT NOT NULL,
    qty BIGINT NOT NULL CHECK (qty > 0),
    unit_price BIGINT NOT NULL CHECK (unit_price >= 0),
    price_version BIGINT NOT NULL CHECK (price_version >= 1),
    status TEXT NOT NULL CHECK (status IN ('ACTIVE', 'PAYMENT_PENDING', 'CONFIRMED', 'RELEASED', 'EXPIRED')),
    expires_at TIMESTAMPTZ NOT NULL,
    payment_deadline TIMESTAMPTZ,
    order_id UUID,
    payment_attempt_id UUID,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    FOREIGN KEY (store_id, product_id) REFERENCES inventory.stocks(store_id, product_id)
);

CREATE UNIQUE INDEX one_live_reservation_per_product
    ON inventory.reservations (user_id, product_id)
    WHERE status IN ('ACTIVE', 'PAYMENT_PENDING');

CREATE INDEX idx_inventory_reservations_active_expiry
    ON inventory.reservations (expires_at, id)
    WHERE status = 'ACTIVE';

CREATE INDEX idx_inventory_reservations_payment_expiry
    ON inventory.reservations (payment_deadline, id)
    WHERE status = 'PAYMENT_PENDING';

CREATE INDEX idx_inventory_reservations_stock_live
    ON inventory.reservations (store_id, product_id, id)
    WHERE status IN ('ACTIVE', 'PAYMENT_PENDING');

CREATE TABLE inventory.outbox_events (
    event_id UUID PRIMARY KEY,
    aggregate_type TEXT NOT NULL,
    aggregate_id JSONB NOT NULL,
    aggregate_version BIGINT NOT NULL CHECK (aggregate_version >= 1),
    event_type TEXT NOT NULL,
    routing_key TEXT NOT NULL,
    payload JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'PUBLISHING', 'PUBLISHED', 'FAILED', 'DEAD_LETTER')),
    attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    next_retry_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    lease_owner UUID,
    lease_expires_at TIMESTAMPTZ,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ,
    UNIQUE (aggregate_type, aggregate_id, aggregate_version)
);

CREATE INDEX idx_inventory_outbox_unpublished ON inventory.outbox_events (aggregate_type, aggregate_id, aggregate_version) WHERE status != 'PUBLISHED';
CREATE INDEX idx_inventory_outbox_due ON inventory.outbox_events (next_retry_at) WHERE status IN ('PENDING', 'FAILED');
CREATE INDEX idx_inventory_outbox_published_at ON inventory.outbox_events (published_at) WHERE status = 'PUBLISHED';

-- +goose Down
DROP TABLE inventory.outbox_events;
DROP TABLE inventory.reservations;
DROP TABLE inventory.stocks;
DROP TABLE inventory.product_projection;
