-- +goose Up
CREATE SCHEMA checkout;

-- +goose Down
DROP SCHEMA checkout;
