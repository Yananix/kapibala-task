-- Add idempotency_key to jobs so retried/concurrent POST /api/groups requests
-- never create duplicate groups or duplicate create_group jobs.

ALTER TABLE jobs
  ADD COLUMN IF NOT EXISTS idempotency_key TEXT;

CREATE UNIQUE INDEX IF NOT EXISTS uq_jobs_type_idempotency_key
  ON jobs (type, idempotency_key)
  WHERE idempotency_key IS NOT NULL;
