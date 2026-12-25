-- +goose Up
CREATE SCHEMA notification;

-- +goose Down
DROP SCHEMA notification;
