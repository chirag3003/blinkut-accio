-- +goose Up
CREATE TABLE checkout.orders (
    id UUID PRIMARY KEY,
    user_id UUID NOT NULL,
    reservation_id UUID NOT NULL UNIQUE,
    status TEXT NOT NULL CHECK (status IN (
        'PROCESSING', 'PENDING', 'PAYMENT_FAILED', 'CONFIRMED',
        'EXPIRED', 'CANCELLED', 'REFUND_PENDING', 'REFUNDED'
    )),
    current_attempt_id UUID,
    fulfilling_attempt_id UUID,
    store_id TEXT,
    product_id TEXT,
    product_name TEXT,
    qty BIGINT CHECK (qty IS NULL OR qty > 0),
    unit_price BIGINT CHECK (unit_price IS NULL OR unit_price >= 0),
    price_version BIGINT CHECK (price_version IS NULL OR price_version >= 1),
    amount BIGINT CHECK (amount IS NULL OR amount >= 0),
    currency TEXT NOT NULL DEFAULT 'INR' CHECK (currency = 'INR'),
    reservation_expires_at TIMESTAMPTZ,
    event_version BIGINT NOT NULL DEFAULT 0 CHECK (event_version >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    confirmed_at TIMESTAMPTZ
);

CREATE TABLE checkout.payment_attempts (
    id UUID PRIMARY KEY,
    order_id UUID NOT NULL REFERENCES checkout.orders(id) ON DELETE CASCADE,
    attempt_number INTEGER NOT NULL CHECK (attempt_number >= 1),
    provider_payment_id TEXT,
    reservation_id UUID NOT NULL,
    store_id TEXT,
    product_id TEXT,
    product_name TEXT,
    qty BIGINT CHECK (qty IS NULL OR qty > 0),
    unit_price BIGINT CHECK (unit_price IS NULL OR unit_price >= 0),
    price_version BIGINT CHECK (price_version IS NULL OR price_version >= 1),
    amount BIGINT CHECK (amount IS NULL OR amount >= 0),
    currency TEXT NOT NULL DEFAULT 'INR' CHECK (currency = 'INR'),
    payment_status TEXT NOT NULL CHECK (payment_status IN ('CREATED', 'PENDING', 'SUCCEEDED', 'FAILED', 'TIMED_OUT')),
    refund_status TEXT NOT NULL DEFAULT 'NONE' CHECK (refund_status IN ('NONE', 'PENDING', 'REFUNDED', 'FAILED')),
    payment_deadline TIMESTAMPTZ,
    refund_id TEXT,
    refund_reason TEXT,
    refund_requested_at TIMESTAMPTZ,
    refunded_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (order_id, attempt_number)
);

CREATE UNIQUE INDEX one_live_attempt_per_order
    ON checkout.payment_attempts (order_id)
    WHERE payment_status IN ('CREATED', 'PENDING');

CREATE UNIQUE INDEX idx_checkout_attempts_provider_payment_id
    ON checkout.payment_attempts (provider_payment_id)
    WHERE provider_payment_id IS NOT NULL;

CREATE INDEX idx_checkout_attempts_order_id
    ON checkout.payment_attempts (order_id, created_at);

CREATE TABLE checkout.sagas (
    id UUID PRIMARY KEY,
    order_id UUID NOT NULL REFERENCES checkout.orders(id) ON DELETE CASCADE,
    payment_attempt_id UUID NOT NULL UNIQUE REFERENCES checkout.payment_attempts(id) ON DELETE CASCADE,
    current_step TEXT NOT NULL CHECK (current_step IN (
        'ORDER_CREATED', 'INVENTORY_LOCKED', 'PAYMENT_INITIATED',
        'PAYMENT_SUCCEEDED', 'INVENTORY_CONFIRMED', 'COMPLETED',
        'COMPENSATING_FAILURE', 'COMPENSATING_REFUND', 'COMPENSATED', 'FAILED'
    )),
    status TEXT NOT NULL CHECK (status IN ('IN_PROGRESS', 'COMPLETED', 'FAILED', 'COMPENSATING', 'COMPENSATED', 'STUCK')),
    retry_count INTEGER NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
    next_retry_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    lease_owner UUID,
    lease_expires_at TIMESTAMPTZ,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_checkout_sagas_due
    ON checkout.sagas (next_retry_at, id)
    WHERE status IN ('IN_PROGRESS', 'COMPENSATING');

CREATE TABLE checkout.idempotency_keys (
    user_id UUID NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash BYTEA NOT NULL,
    order_id UUID NOT NULL REFERENCES checkout.orders(id) ON DELETE CASCADE,
    payment_attempt_id UUID NOT NULL REFERENCES checkout.payment_attempts(id) ON DELETE CASCADE,
    status TEXT NOT NULL CHECK (status IN ('PROCESSING', 'COMPLETED')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (user_id, idempotency_key)
);

CREATE INDEX idx_checkout_idempotency_keys_attempt
    ON checkout.idempotency_keys (payment_attempt_id);

CREATE TABLE checkout.outbox_events (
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

CREATE INDEX idx_checkout_outbox_unpublished
    ON checkout.outbox_events (aggregate_type, aggregate_id, aggregate_version)
    WHERE status != 'PUBLISHED';

CREATE INDEX idx_checkout_outbox_due
    ON checkout.outbox_events (next_retry_at)
    WHERE status IN ('PENDING', 'FAILED');

CREATE INDEX idx_checkout_outbox_published_at
    ON checkout.outbox_events (published_at)
    WHERE status = 'PUBLISHED';

CREATE TABLE checkout.mock_payments (
    payment_id TEXT PRIMARY KEY,
    payment_attempt_id UUID NOT NULL UNIQUE,
    order_id UUID NOT NULL,
    amount BIGINT NOT NULL CHECK (amount >= 0),
    currency TEXT NOT NULL CHECK (currency = 'INR'),
    scenario TEXT NOT NULL CHECK (scenario IN (
        'mixed', 'success', 'failure', 'duplicate',
        'missing', 'timeout', 'late_success', 'manual'
    )),
    status TEXT NOT NULL CHECK (status IN ('PENDING', 'SUCCEEDED', 'FAILED')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- +goose Down
DROP TABLE checkout.mock_payments;
DROP TABLE checkout.outbox_events;
DROP TABLE checkout.idempotency_keys;
DROP TABLE checkout.sagas;
DROP TABLE checkout.payment_attempts;
DROP TABLE checkout.orders;
