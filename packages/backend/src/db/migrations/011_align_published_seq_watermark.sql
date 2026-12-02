-- Align `system_events_published_seq` watermark with historical `system_events.seq`
-- so upgrading from schema 9 (with historical seq gaps or deleted rows) to >= 10
-- never produces a post-upgrade `published_seq` smaller than a client's pre-upgrade `sinceSeq`.

DO $$
DECLARE
  serial_seq_name TEXT;
  serial_last BIGINT := 0;
  serial_called BOOLEAN := FALSE;
  max_raw_seq BIGINT := 0;
  max_pub_seq BIGINT := 0;
  target_val BIGINT := 0;
BEGIN
  SELECT COALESCE(MAX(seq), 0), COALESCE(MAX(published_seq), 0)
  INTO max_raw_seq, max_pub_seq
  FROM system_events;

  serial_seq_name := pg_get_serial_sequence('system_events', 'seq');
  IF serial_seq_name IS NOT NULL THEN
    EXECUTE format('SELECT last_value, is_called FROM %s', serial_seq_name)
    INTO serial_last, serial_called;
  END IF;

  -- If 010 compacted historical gaps (published_seq < seq) and no post-gap sequence has
  -- surpassed max_raw_seq yet, restore published_seq = seq for those historical rows.
  IF EXISTS (SELECT 1 FROM system_events WHERE published_seq IS NOT NULL AND published_seq < seq)
     AND max_pub_seq <= max_raw_seq THEN
    UPDATE system_events SET published_seq = NULL;
    UPDATE system_events SET published_seq = seq;
    max_pub_seq := max_raw_seq;
  END IF;

  target_val := GREATEST(
    max_raw_seq,
    max_pub_seq,
    CASE WHEN serial_called THEN serial_last ELSE 0 END
  );

  IF target_val > 0 THEN
    PERFORM setval('system_events_published_seq', target_val, true);
  ELSE
    PERFORM setval('system_events_published_seq', 1, false);
  END IF;
END $$;
