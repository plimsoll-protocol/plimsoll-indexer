-- Migration for encrypted reporter metadata at rest
ALTER TABLE reporters ADD COLUMN IF NOT EXISTS encrypted_metadata BYTEA;
