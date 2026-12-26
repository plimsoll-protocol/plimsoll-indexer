-- Reporter score decay (#267). reputation_score is computed for reporters that
-- have gone dark, and score_updated_at records when the worker last wrote it.
-- Both are nullable: NULL means no score has been computed or reported yet.
ALTER TABLE reporters ADD COLUMN IF NOT EXISTS score_updated_at TIMESTAMPTZ;
