CREATE EXTENSION IF NOT EXISTS pg_trgm;

ALTER TABLE assets ADD COLUMN IF NOT EXISTS search_vector tsvector GENERATED ALWAYS AS (to_tsvector('english', coalesce(code, '') || ' ' || coalesce(issuer, ''))) STORED;
CREATE INDEX IF NOT EXISTS idx_assets_search ON assets USING gin(search_vector);

ALTER TABLE reporters ADD COLUMN IF NOT EXISTS search_vector tsvector GENERATED ALWAYS AS (to_tsvector('english', coalesce(name, '') || ' ' || coalesce(reporter, ''))) STORED;
CREATE INDEX IF NOT EXISTS idx_reporters_search ON reporters USING gin(search_vector);
