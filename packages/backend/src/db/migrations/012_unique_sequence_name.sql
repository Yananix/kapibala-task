-- Deduplicate existing sequences with identical names (keeping the newest row per name
-- and re-pointing any historical sequence_runs to the kept sequence), then enforce unique names.

UPDATE sequences
SET name = btrim(name)
WHERE name <> btrim(name);

WITH ranked AS (
  SELECT
    id,
    name,
    FIRST_VALUE(id) OVER (PARTITION BY name ORDER BY created_at DESC, id DESC) AS keep_id,
    ROW_NUMBER() OVER (PARTITION BY name ORDER BY created_at DESC, id DESC) AS rn
  FROM sequences
),
dups AS (
  SELECT id, keep_id
  FROM ranked
  WHERE rn > 1
)
UPDATE sequence_runs sr
SET sequence_id = dups.keep_id
FROM dups
WHERE sr.sequence_id = dups.id;

WITH ranked AS (
  SELECT
    id,
    ROW_NUMBER() OVER (PARTITION BY name ORDER BY created_at DESC, id DESC) AS rn
  FROM sequences
)
DELETE FROM sequences s
USING ranked r
WHERE s.id = r.id
  AND r.rn > 1;

CREATE UNIQUE INDEX IF NOT EXISTS uq_sequences_name ON sequences (name);
