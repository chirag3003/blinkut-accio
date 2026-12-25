-- +goose Up
CREATE TABLE catalog.stores (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    latitude DOUBLE PRECISION NOT NULL CHECK (latitude >= -85.05112878 AND latitude <= 85.05112878),
    longitude DOUBLE PRECISION NOT NULL CHECK (longitude >= -180 AND longitude <= 180),
    service_radius_m INTEGER NOT NULL CHECK (service_radius_m >= 0),
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    is_evaluation BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_catalog_stores_discovery ON catalog.stores (id) WHERE is_active = TRUE AND is_evaluation = FALSE;

CREATE TABLE catalog.categories (
    id UUID PRIMARY KEY,
    name TEXT NOT NULL,
    image_url TEXT,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE catalog.products (
    id TEXT PRIMARY KEY,
    category_id UUID REFERENCES catalog.categories(id),
    name TEXT NOT NULL,
    description TEXT,
    brand TEXT,
    quantity NUMERIC NOT NULL CHECK (quantity > 0),
    unit TEXT NOT NULL,
    mrp BIGINT NOT NULL CHECK (mrp >= 0),
    selling_price BIGINT NOT NULL CHECK (selling_price >= 0 AND selling_price <= mrp),
    price_version BIGINT NOT NULL DEFAULT 1 CHECK (price_version >= 1),
    image_url TEXT,
    is_flash_sale BOOLEAN NOT NULL DEFAULT FALSE,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    is_evaluation BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE catalog.outbox_events (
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

CREATE INDEX idx_catalog_outbox_unpublished ON catalog.outbox_events (aggregate_type, aggregate_id, aggregate_version) WHERE status != 'PUBLISHED';
CREATE INDEX idx_catalog_outbox_due ON catalog.outbox_events (next_retry_at) WHERE status IN ('PENDING', 'FAILED');
CREATE INDEX idx_catalog_outbox_published_at ON catalog.outbox_events (published_at) WHERE status = 'PUBLISHED';

-- +goose Down
DROP TABLE catalog.outbox_events;
DROP TABLE catalog.products;
DROP TABLE catalog.categories;
DROP TABLE catalog.stores;
