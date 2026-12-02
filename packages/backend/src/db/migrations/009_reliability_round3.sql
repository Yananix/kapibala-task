-- Round 3 reliability hardening:
-- 1. F9: Commit-time PostgreSQL LISTEN/NOTIFY trigger on `system_events` so late-committing
--    transactions (even 100+ seqs or many seconds behind) push immediately upon COMMIT.
-- 2. F5: Persist `pending_tool_use` on `agent_runs` so crash/reconciliation recovery resumes
--    in-flight side-effecting tool calls without re-invoking `/agent/turn` or losing state.

CREATE OR REPLACE FUNCTION notify_kapibala_system_event()
RETURNS trigger AS $$
BEGIN
  PERFORM pg_notify('kapibala_system_events', NEW.seq::text);
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_system_events_notify ON system_events;
CREATE TRIGGER trg_system_events_notify
  AFTER INSERT ON system_events
  FOR EACH ROW
  EXECUTE FUNCTION notify_kapibala_system_event();

ALTER TABLE agent_runs
  ADD COLUMN IF NOT EXISTS pending_tool_use JSONB;
