-- Store per-sequence default vars and stepVars so selecting a sequence
-- automatically pre-fills the defaults configured at creation time.

ALTER TABLE sequences
  ADD COLUMN IF NOT EXISTS default_vars JSONB NOT NULL DEFAULT '{}'::jsonb,
  ADD COLUMN IF NOT EXISTS default_step_vars JSONB NOT NULL DEFAULT '{}'::jsonb;

-- Backfill existing sequences from their most recent run's vars/step_vars if available.
WITH latest_runs AS (
  SELECT DISTINCT ON (sequence_id)
    sequence_id,
    vars,
    step_vars
  FROM sequence_runs
  ORDER BY sequence_id, created_at DESC, id DESC
)
UPDATE sequences s
SET
  default_vars = COALESCE(lr.vars, '{}'::jsonb),
  default_step_vars = COALESCE(lr.step_vars, '{}'::jsonb)
FROM latest_runs lr
WHERE s.id = lr.sequence_id
  AND s.default_vars = '{}'::jsonb
  AND s.default_step_vars = '{}'::jsonb;
