-- Round 4 (F9): Strictly monotonic commit-order WS sequence numbers.
-- PostgreSQL BIGSERIAL `system_events.seq` is allocated at INSERT time (before COMMIT),
-- so a late-committing transaction can have a smaller `seq` than already-delivered events.
-- `published_seq` is assigned ONLY AFTER COMMIT under a serialized advisory lock, guaranteeing
-- strictly monotonically increasing WS `seq` on every live connection and across `sinceSeq` replay.

CREATE SEQUENCE IF NOT EXISTS system_events_published_seq;

ALTER TABLE system_events
  ADD COLUMN IF NOT EXISTS published_seq BIGINT;

CREATE UNIQUE INDEX IF NOT EXISTS uq_system_events_published_seq
  ON system_events(published_seq)
  WHERE published_seq IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_system_events_unpublished
  ON system_events(seq)
  WHERE published_seq IS NULL;

-- Backfill any pre-existing committed events in seq order
WITH existing AS (
  SELECT seq
  FROM system_events
  WHERE published_seq IS NULL
  ORDER BY seq ASC
)
UPDATE system_events e
SET published_seq = nextval('system_events_published_seq')
FROM existing x
WHERE e.seq = x.seq;
