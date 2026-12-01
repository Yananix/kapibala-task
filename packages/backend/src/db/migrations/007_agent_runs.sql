CREATE TABLE IF NOT EXISTS agent_runs (
  id TEXT PRIMARY KEY,
  group_id TEXT NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
  status TEXT NOT NULL CHECK (status IN ('running', 'finished', 'failed', 'blocked', 'cancelled')),
  end_reason TEXT
    CHECK (end_reason IS NULL OR end_reason IN ('final', 'budget_exhausted', 'wall_clock', 'protocol_errors', 'audit_blocked', 'cancelled')),
  summary TEXT,
  messages_history JSONB NOT NULL DEFAULT '[]'::jsonb,
  step_count INTEGER NOT NULL DEFAULT 0,
  consecutive_protocol_errors INTEGER NOT NULL DEFAULT 0,
  elapsed_active_ms BIGINT NOT NULL DEFAULT 0,
  used_tool_use_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
  repeated_get_recent_count INTEGER NOT NULL DEFAULT 0,
  last_get_recent_limit INTEGER,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_agent_runs_one_running_per_group
  ON agent_runs(group_id)
  WHERE status = 'running';

CREATE INDEX IF NOT EXISTS idx_agent_runs_group_created
  ON agent_runs(group_id, created_at DESC);

CREATE TABLE IF NOT EXISTS agent_run_steps (
  id BIGSERIAL PRIMARY KEY,
  run_id TEXT NOT NULL REFERENCES agent_runs(id) ON DELETE CASCADE,
  step_index INTEGER NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('tool_use', 'final', 'protocol_error')),
  tool_use_id TEXT,
  name TEXT,
  input JSONB,
  result_summary TEXT,
  is_error BOOLEAN NOT NULL DEFAULT FALSE,
  error_code TEXT,
  audit_verdict TEXT,
  raw_response TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_agent_run_steps_run_id
  ON agent_run_steps(run_id, step_index ASC, id ASC);

CREATE TABLE IF NOT EXISTS agent_pending_messages (
  id BIGSERIAL PRIMARY KEY,
  group_id TEXT NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
  msg_id TEXT NOT NULL,
  sender_platform_user_id TEXT NOT NULL,
  text TEXT NOT NULL,
  sent_at TIMESTAMPTZ NOT NULL,
  claimed_by_run_id TEXT REFERENCES agent_runs(id) ON DELETE SET NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE (group_id, msg_id)
);

CREATE INDEX IF NOT EXISTS idx_agent_pending_unclaimed
  ON agent_pending_messages(group_id, sent_at ASC)
  WHERE claimed_by_run_id IS NULL;

CREATE TABLE IF NOT EXISTS agent_idempotency_keys (
  run_id TEXT NOT NULL REFERENCES agent_runs(id) ON DELETE CASCADE,
  idempotency_key TEXT NOT NULL,
  client_msg_id TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (run_id, idempotency_key)
);

CREATE TABLE IF NOT EXISTS agent_tool_executions (
  run_id TEXT NOT NULL REFERENCES agent_runs(id) ON DELETE CASCADE,
  tool_use_id TEXT NOT NULL,
  tool_name TEXT NOT NULL,
  result_content TEXT NOT NULL,
  is_error BOOLEAN NOT NULL DEFAULT FALSE,
  error_code TEXT,
  audit_verdict TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (run_id, tool_use_id)
);
