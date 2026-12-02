-- F2: Member event watermarks so out-of-order member_joined cannot resurrect a left member
CREATE TABLE IF NOT EXISTS group_member_event_watermarks (
  group_id TEXT NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
  platform_user_id TEXT NOT NULL,
  last_event_id BIGINT NOT NULL DEFAULT 0,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (group_id, platform_user_id)
);

-- F3 & F11: Job lease for multi-instance recovery and single running leave_all per group
ALTER TABLE jobs
  ADD COLUMN IF NOT EXISTS lease_owner TEXT,
  ADD COLUMN IF NOT EXISTS lease_until TIMESTAMPTZ;

CREATE UNIQUE INDEX IF NOT EXISTS uq_jobs_one_running_leave_all_per_group
  ON jobs(group_id)
  WHERE type = 'leave_all' AND status = 'running';

-- F5: Agent run lease for multi-instance single-runner protection & kick write-ahead intent
ALTER TABLE agent_runs
  ADD COLUMN IF NOT EXISTS lease_owner TEXT,
  ADD COLUMN IF NOT EXISTS lease_until TIMESTAMPTZ;

ALTER TABLE agent_tool_executions
  ADD COLUMN IF NOT EXISTS status TEXT NOT NULL DEFAULT 'completed'
    CHECK (status IN ('pending', 'completed'));

-- F6: Track first 504 timeout deadline separately for strict 5s / post-503 2s SLA
ALTER TABLE messages
  ADD COLUMN IF NOT EXISTS first_timeout_at TIMESTAMPTZ;
