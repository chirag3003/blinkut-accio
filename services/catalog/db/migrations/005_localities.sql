-- +goose Up
-- Localities are the manual location choice of Flow 02. Store management is
-- seed-driven; the seed command creates the sale's stores and localities.
CREATE TABLE catalog.localities (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    city TEXT NOT NULL,
    latitude DOUBLE PRECISION NOT NULL CHECK (latitude >= -85.05112878 AND latitude <= 85.05112878),
    longitude DOUBLE PRECISION NOT NULL CHECK (longitude >= -180 AND longitude <= 180),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- +goose Down
DROP TABLE catalog.localities;
