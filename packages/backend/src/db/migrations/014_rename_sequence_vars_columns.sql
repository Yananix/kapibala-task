-- Rename sequence default variable columns to vars / step_vars for consistency.

DO $$
BEGIN
  IF EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = 'public' AND table_name = 'sequences' AND column_name = 'default_vars'
  ) THEN
    ALTER TABLE sequences RENAME COLUMN default_vars TO vars;
  END IF;

  IF EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = 'public' AND table_name = 'sequences' AND column_name = 'default_step_vars'
  ) THEN
    ALTER TABLE sequences RENAME COLUMN default_step_vars TO step_vars;
  END IF;
END $$;
