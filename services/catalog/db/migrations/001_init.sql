-- +goose Up
CREATE SCHEMA catalog;

-- +goose Down
DROP SCHEMA catalog;
