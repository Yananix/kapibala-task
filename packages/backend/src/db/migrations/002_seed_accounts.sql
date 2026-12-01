INSERT INTO accounts (id, status, platform_user_id)
VALUES
  ('acc-1', 'idle', NULL),
  ('acc-2', 'idle', NULL),
  ('acc-3', 'idle', NULL),
  ('acc-4', 'idle', NULL),
  ('acc-5', 'idle', NULL),
  ('acc-6', 'idle', NULL)
ON CONFLICT (id) DO NOTHING;
