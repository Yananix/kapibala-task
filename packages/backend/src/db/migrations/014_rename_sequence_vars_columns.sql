-- Rename sequence default variable columns to vars / step_vars for consistency (idempotent).

DO $$
BEGIN
  IF EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = 'public' AND table_name = 'sequences' AND column_name = 'default_vars'
  ) THEN
    IF EXISTS (
      SELECT 1 FROM information_schema.columns
      WHERE table_schema = 'public' AND table_name = 'sequences' AND column_name = 'vars'
    ) THEN
      ALTER TABLE sequences DROP COLUMN default_vars;
    ELSE
      ALTER TABLE sequences RENAME COLUMN default_vars TO vars;
    END IF;
  END IF;

  IF EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = 'public' AND table_name = 'sequences' AND column_name = 'default_step_vars'
  ) THEN
    IF EXISTS (
      SELECT 1 FROM information_schema.columns
      WHERE table_schema = 'public' AND table_name = 'sequences' AND column_name = 'step_vars'
    ) THEN
      ALTER TABLE sequences DROP COLUMN default_step_vars;
    ELSE
      ALTER TABLE sequences RENAME COLUMN default_step_vars TO step_vars;
    END IF;
  END IF;
END $$;
