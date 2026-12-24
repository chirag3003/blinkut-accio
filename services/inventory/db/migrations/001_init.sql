-- +goose Up
CREATE SCHEMA inventory;

-- +goose Down
DROP SCHEMA inventory;
