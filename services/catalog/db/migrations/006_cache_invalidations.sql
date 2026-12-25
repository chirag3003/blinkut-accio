-- +goose Up
-- Cached products and categories to invalidate. A trigger records them in the
-- changing transaction, so a committed change is never forgotten: Catalog
-- deletes a row only after Redis accepted the invalidation.
CREATE TABLE catalog.cache_invalidations (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    cache_name TEXT NOT NULL,
    entry_id TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- +goose StatementBegin
CREATE FUNCTION catalog.record_cache_invalidation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO catalog.cache_invalidations (cache_name, entry_id)
    VALUES (TG_TABLE_NAME, CASE TG_OP WHEN 'DELETE' THEN OLD.id::text ELSE NEW.id::text END);
    RETURN NULL;
END $$;
-- +goose StatementEnd

CREATE TRIGGER invalidate_cache AFTER INSERT OR UPDATE OR DELETE ON catalog.products
    FOR EACH ROW EXECUTE FUNCTION catalog.record_cache_invalidation();
CREATE TRIGGER invalidate_cache AFTER INSERT OR UPDATE OR DELETE ON catalog.categories
    FOR EACH ROW EXECUTE FUNCTION catalog.record_cache_invalidation();

-- +goose Down
DROP TRIGGER invalidate_cache ON catalog.categories;
DROP TRIGGER invalidate_cache ON catalog.products;
DROP FUNCTION catalog.record_cache_invalidation();
DROP TABLE catalog.cache_invalidations;
