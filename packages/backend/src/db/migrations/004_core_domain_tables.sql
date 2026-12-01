CREATE TABLE IF NOT EXISTS groups (
  id TEXT PRIMARY KEY,
  gateway_group_id TEXT NOT NULL UNIQUE,
  status TEXT NOT NULL DEFAULT 'active'
    CHECK (status IN ('active', 'unreachable', 'left')),
  creator_account_id TEXT NOT NULL REFERENCES accounts(id),
  agent_enabled BOOLEAN NOT NULL DEFAULT FALSE,
  auto_kick_enabled BOOLEAN NOT NULL DEFAULT FALSE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS group_members (
  group_id TEXT NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
  platform_user_id TEXT NOT NULL,
  account_id TEXT REFERENCES accounts(id),
  role TEXT NOT NULL CHECK (role IN ('creator', 'admin', 'member')),
  joined_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (group_id, platform_user_id)
);

CREATE INDEX IF NOT EXISTS idx_group_members_account_id ON group_members(account_id);

CREATE TABLE IF NOT EXISTS messages (
  id BIGSERIAL PRIMARY KEY,
  group_id TEXT NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
  msg_id TEXT,
  client_msg_id TEXT UNIQUE,
  sender_account_id TEXT REFERENCES accounts(id),
  sender_platform_user_id TEXT NOT NULL,
  is_own BOOLEAN NOT NULL DEFAULT FALSE,
  text TEXT NOT NULL,
  sent_at TIMESTAMPTZ NOT NULL,
  delivery_status TEXT
    CHECK (delivery_status IS NULL OR delivery_status IN ('queued', 'accepted', 'sent', 'failed', 'unknown', 'cancelled')),
  fail_code TEXT,
  retry_count INTEGER NOT NULL DEFAULT 0,
  timeout_at TIMESTAMPTZ,
  media_url TEXT,
  local_file_path TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_messages_group_msg_id
  ON messages(group_id, msg_id)
  WHERE msg_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_messages_group_sent_at_id
  ON messages(group_id, sent_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_messages_sender_queued
  ON messages(sender_account_id, created_at ASC)
  WHERE delivery_status = 'queued';

CREATE TABLE IF NOT EXISTS sequences (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  steps JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS sequence_runs (
  id TEXT PRIMARY KEY,
  group_id TEXT NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
  sequence_id TEXT NOT NULL REFERENCES sequences(id),
  status TEXT NOT NULL CHECK (status IN ('running', 'finished', 'failed', 'stopped')),
  current_step_index INTEGER NOT NULL DEFAULT 1,
  vars JSONB NOT NULL DEFAULT '{}'::jsonb,
  step_vars JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_sequence_runs_one_running_per_group
  ON sequence_runs(group_id)
  WHERE status = 'running';

CREATE TABLE IF NOT EXISTS sequence_run_steps (
  id BIGSERIAL PRIMARY KEY,
  run_id TEXT NOT NULL REFERENCES sequence_runs(id) ON DELETE CASCADE,
  step_index INTEGER NOT NULL,
  account_role TEXT NOT NULL CHECK (account_role IN ('admin', 'member')),
  account_id TEXT REFERENCES accounts(id),
  text_template TEXT NOT NULL,
  rendered_text TEXT NOT NULL,
  delay_seconds INTEGER NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('pending', 'accepted', 'sent', 'skipped', 'failed')),
  scheduled_at TIMESTAMPTZ,
  sent_at TIMESTAMPTZ,
  client_msg_id TEXT,
  resolved_vars JSONB NOT NULL DEFAULT '{}'::jsonb,
  var_sources JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE (run_id, step_index)
);

CREATE INDEX IF NOT EXISTS idx_sequence_run_steps_account_pending
  ON sequence_run_steps(account_id)
  WHERE status = 'pending';
