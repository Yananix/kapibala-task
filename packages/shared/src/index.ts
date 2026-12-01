export type AccountStatus =
  | 'idle'
  | 'online'
  | 'rate_limited'
  | 'disconnected'
  | 'suspended'
  | 'session_expired';

export const TERMINAL_ACCOUNT_STATUSES = ['suspended', 'session_expired'] as const;

export type TerminalAccountStatus = (typeof TERMINAL_ACCOUNT_STATUSES)[number];

export const ALLOWED_ACCOUNT_TRANSITIONS: Readonly<Record<AccountStatus, readonly AccountStatus[]>> = {
  idle: ['online', 'suspended', 'session_expired'],
  online: ['idle', 'rate_limited', 'disconnected', 'suspended', 'session_expired'],
  rate_limited: ['online', 'disconnected', 'suspended', 'session_expired'],
  disconnected: ['idle', 'online', 'suspended', 'session_expired'],
  suspended: [],
  session_expired: [],
};

export function isAllowedAccountTransition(from: AccountStatus, to: AccountStatus): boolean {
  return ALLOWED_ACCOUNT_TRANSITIONS[from].includes(to);
}

export function isTerminalAccountStatus(status: AccountStatus): status is TerminalAccountStatus {
  return status === 'suspended' || status === 'session_expired';
}

export type GroupStatus = 'active' | 'unreachable' | 'left';
export type GroupMemberRole = 'creator' | 'admin' | 'member';
export type DeliveryStatus = 'queued' | 'accepted' | 'sent' | 'failed' | 'unknown' | 'cancelled';

export type AgentRunStatus = 'running' | 'finished' | 'failed' | 'blocked' | 'cancelled';
export type AgentRunEndReason =
  | 'final'
  | 'budget_exhausted'
  | 'wall_clock'
  | 'protocol_errors'
  | 'audit_blocked'
  | 'cancelled';
export type AgentStepKind = 'tool_use' | 'final' | 'protocol_error';

export type SequenceRunStatus = 'running' | 'finished' | 'failed' | 'stopped';
export type SequenceStepStatus = 'pending' | 'accepted' | 'sent' | 'skipped' | 'failed';
export type JobStatus = 'running' | 'finished' | 'failed';
export type UserRole = 'admin' | 'viewer';

export interface ApiErrorBody {
  error: {
    code: string;
    message: string;
    requestId: string;
    [key: string]: unknown;
  };
}

export type WsEventType =
  | 'account_status_changed'
  | 'account_terminal'
  | 'inconsistency'
  | 'message'
  | 'agent_run'
  | 'sequence_run';

export interface WsEventFrame<T = Record<string, unknown>> {
  seq: number;
  type: WsEventType;
  payload: T;
}
