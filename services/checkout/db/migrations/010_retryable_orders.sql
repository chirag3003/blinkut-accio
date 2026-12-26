-- +goose Up
CREATE INDEX idx_checkout_orders_retryable ON checkout.orders (id) WHERE status = 'PAYMENT_FAILED';

-- +goose Down
DROP INDEX checkout.idx_checkout_orders_retryable;
