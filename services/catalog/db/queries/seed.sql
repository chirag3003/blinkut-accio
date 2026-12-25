-- name: InsertSeedStore :execrows
INSERT INTO catalog.stores (id, name, latitude, longitude, service_radius_m, is_active, is_evaluation)
VALUES ($1, $2, $3, $4, $5, TRUE, FALSE)
ON CONFLICT (id) DO NOTHING;

-- name: InsertSeedLocality :execrows
INSERT INTO catalog.localities (id, name, city, latitude, longitude)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (id) DO NOTHING;

-- name: InsertSeedCategory :execrows
INSERT INTO catalog.categories (id, name, image_url, is_active)
VALUES ($1, $2, $3, TRUE)
ON CONFLICT (id) DO NOTHING;
