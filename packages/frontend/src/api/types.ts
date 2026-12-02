import type {
  AccountStatus,
  AgentRunEndReason,
  AgentRunStatus,
  AgentStepKind,
  DeliveryStatus,
  GroupMemberRole,
  GroupStatus,
  JobStatus,
  SequenceRunStatus,
  SequenceStepStatus,
  UserRole,
} from '@kapibala/shared';

export interface UserInfo {
  id: string;
  username: string;
  role: UserRole;
}

export interface AccountDto {
  id: string;
  status: AccountStatus;
  platformUserId: string | null;
  rateLimitedUntil: string | null;
}

export interface GroupMemberDto {
  accountId: string | null;
  platformUserId: string;
  role: GroupMemberRole;
}

export interface GroupDto {
  id: string;
  gatewayGroupId: string;
  status: GroupStatus;
  creatorAccountId: string;
  agentEnabled: boolean;
  autoKickEnabled: boolean;
  members: GroupMemberDto[];
  activeSequenceRunId: string | null;
  activeAgentRunId: string | null;
}

export interface JobDto {
  status: JobStatus;
  errors: Array<{ step: string; code: string }>;
}

export interface MessageDto {
  msgId: string | null;
  clientMsgId: string | null;
  senderPlatformUserId: string;
  isOwn: boolean;
  text: string;
  sentAt: string;
  deliveryStatus: DeliveryStatus | null;
  failCode: string | null;
}

export interface MessagesPageDto {
  items: MessageDto[];
  nextCursor: string | null;
}

export interface AgentRunStepDto {
  kind: AgentStepKind;
  toolUseId: string | null;
  name: string | null;
  input: Record<string, unknown> | null;
  resultSummary: string | null;
  isError: boolean;
  errorCode: string | null;
  auditVerdict: string | null;
  rawResponse: string | null;
}

export interface AgentRunDto {
  id: string;
  groupId: string;
  status: AgentRunStatus;
  endReason: AgentRunEndReason | null;
  summary: string | null;
  createdAt?: string;
  steps?: AgentRunStepDto[];
}

export interface SequenceStepDef {
  index: number;
  accountRole: 'admin' | 'member';
  text: string;
  delaySeconds: number;
}

export interface SequenceDto {
  id: string;
  name: string;
  steps: SequenceStepDef[];
  vars?: Record<string, string>;
  stepVars?: Record<string, Record<string, string>>;
  createdAt?: string;
}

export interface SequenceRunStepDto {
  index: number;
  status: SequenceStepStatus;
  scheduledAt: string | null;
  sentAt: string | null;
  clientMsgId: string | null;
  resolvedVars: Record<string, string>;
  varSources: Record<string, string>;
}

export interface SequenceRunDto {
  id?: string;
  status: SequenceRunStatus;
  currentStepIndex: number;
  steps: SequenceRunStepDto[];
}
