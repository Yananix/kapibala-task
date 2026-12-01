import { randomUUID } from 'node:crypto';
import type {
  AgentRunEndReason,
  AgentRunStatus,
  AgentStepKind,
  WsEventFrame,
} from '@kapibala/shared';
import type pg from 'pg';
import { z } from 'zod';
import { withTransaction } from '../db/pool.js';
import { Errors } from '../errors.js';
import { recordEvent, type EventBus } from '../events/event-bus.js';
import { GatewayClient, GatewayError } from '../gateway/client.js';
import type { MessageService } from '../messages/message-service.js';

export const AGENT_TOOLS = [
  {
    name: 'get_recent_messages',
    description: 'Fetch recent messages in the group ordered by sentAt ascending (max 50).',
    input_schema: {
      type: 'object',
      properties: {
        limit: { type: 'number', description: 'Number of recent messages to fetch (max 50)' },
      },
      required: ['limit'],
    },
  },
  {
    name: 'send_message',
    description: 'Send a text message to the group using an available online service account.',
    input_schema: {
      type: 'object',
      properties: {
        text: { type: 'string', description: 'Message text to send' },
        idempotency_key: { type: 'string', description: 'Unique key to deduplicate retries within this run' },
      },
      required: ['text', 'idempotency_key'],
    },
  },
  {
    name: 'kick_user',
    description: 'Remove a user from the group when autoKickEnabled policy allows it.',
    input_schema: {
      type: 'object',
      properties: {
        platform_user_id: { type: 'string', description: 'Target platform user ID to remove' },
        reason: { type: 'string', description: 'Reason for removing the user' },
      },
      required: ['platform_user_id', 'reason'],
    },
  },
  {
    name: 'finish',
    description: 'Finish the agent run with a summary.',
    input_schema: {
      type: 'object',
      properties: {
        summary: { type: 'string', description: 'Short summary of actions taken' },
      },
      required: ['summary'],
    },
  },
] as const;

const GetRecentInputSchema = z.object({ limit: z.number().finite() }).strict();
const SendMessageInputSchema = z
  .object({ text: z.string().min(1), idempotency_key: z.string().min(1) })
  .strict();
const KickUserInputSchema = z
  .object({ platform_user_id: z.string().min(1), reason: z.string().min(1) })
  .strict();
const FinishInputSchema = z.object({ summary: z.string() }).strict();

const MAX_STEPS = 12;
const MAX_CONSECUTIVE_PROTOCOL_ERRORS = 3;
const MAX_RAW_RESPONSE_BYTES = 2048;
const MAX_TOOL_RESULT_BYTES = 8192;
const MAX_SUMMARY_CHARS = 200;
const MAX_SINGLE_MSG_CHARS = 500;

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
  steps?: AgentRunStepDto[];
}

interface AgentRunRow {
  id: string;
  group_id: string;
  status: AgentRunStatus;
  end_reason: AgentRunEndReason | null;
  summary: string | null;
  messages_history: Array<{ role: 'user' | 'assistant'; content: Array<Record<string, unknown>> }>;
  step_count: number;
  consecutive_protocol_errors: number;
  elapsed_active_ms: string | number;
  used_tool_use_ids: string[];
  repeated_get_recent_count: number;
  last_get_recent_limit: number | null;
}

function truncateUtf8(str: string, maxBytes: number): string {
  const buf = Buffer.from(str, 'utf8');
  if (buf.length <= maxBytes) return str;
  return buf.subarray(0, maxBytes).toString('utf8');
}

function truncateChars(str: string, maxChars: number): string {
  return str.length <= maxChars ? str : str.slice(0, maxChars);
}

function sleep(ms: number): Promise<void> {
  if (ms <= 0) return Promise.resolve();
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function makeToolErrorJson(code: string, message: string, hint?: string): string {
  const obj: Record<string, string> = { code, message };
  if (hint) obj.hint = hint;
  return JSON.stringify(obj);
}

export class AgentService {
  private readonly pool: pg.Pool;
  private readonly agentUrl: string;
  private readonly gateway: GatewayClient;
  private readonly messageService: MessageService;
  private readonly eventBus: EventBus;
  private readonly turnTimeoutMs: number;
  private readonly wallClockLimitMs: number;
  private readonly auditTimeoutMs: number;
  private readonly sendWaitMs: number;

  private readonly activeRunIds = new Set<string>();
  private readonly activePromises = new Set<Promise<void>>();
  private stopped = false;

  constructor(options: {
    pool: pg.Pool;
    agentUrl: string;
    gateway: GatewayClient;
    messageService: MessageService;
    eventBus: EventBus;
    turnTimeoutMs?: number;
    wallClockLimitMs?: number;
    auditTimeoutMs?: number;
    sendWaitMs?: number;
  }) {
    this.pool = options.pool;
    this.agentUrl = options.agentUrl.replace(/\/+$/, '');
    this.gateway = options.gateway;
    this.messageService = options.messageService;
    this.eventBus = options.eventBus;
    this.turnTimeoutMs = options.turnTimeoutMs ?? 12_000;
    this.wallClockLimitMs = options.wallClockLimitMs ?? 60_000;
    this.auditTimeoutMs = options.auditTimeoutMs ?? 5_000;
    this.sendWaitMs = options.sendWaitMs ?? 5_000;
  }

  async stop(): Promise<void> {
    this.stopped = true;
    await Promise.allSettled(Array.from(this.activePromises));
  }

  async getActiveRunIdForGroup(groupId: string): Promise<string | null> {
    const res = await this.pool.query<{ id: string }>(
      "SELECT id FROM agent_runs WHERE group_id = $1 AND status = 'running' LIMIT 1",
      [groupId],
    );
    return res.rows[0]?.id ?? null;
  }

  async getRun(runId: string): Promise<AgentRunDto> {
    const runRes = await this.pool.query<{
      id: string;
      group_id: string;
      status: AgentRunStatus;
      end_reason: AgentRunEndReason | null;
      summary: string | null;
    }>('SELECT id, group_id, status, end_reason, summary FROM agent_runs WHERE id = $1', [runId]);

    const run = runRes.rows[0];
    if (!run) {
      throw Errors.notFound('AGENT_RUN_NOT_FOUND', `Agent run ${runId} not found`);
    }

    const stepsRes = await this.pool.query<{
      kind: AgentStepKind;
      tool_use_id: string | null;
      name: string | null;
      input: Record<string, unknown> | null;
      result_summary: string | null;
      is_error: boolean;
      error_code: string | null;
      audit_verdict: string | null;
      raw_response: string | null;
    }>(
      `SELECT kind, tool_use_id, name, input, result_summary, is_error, error_code, audit_verdict, raw_response
       FROM agent_run_steps
       WHERE run_id = $1
       ORDER BY step_index ASC, id ASC`,
      [runId],
    );

    return {
      id: run.id,
      groupId: run.group_id,
      status: run.status,
      endReason: run.status === 'running' ? null : run.end_reason,
      summary: run.summary,
      steps: stepsRes.rows.map((s) => ({
        kind: s.kind,
        toolUseId: s.tool_use_id,
        name: s.name,
        input: s.input,
        resultSummary: s.result_summary,
        isError: s.is_error,
        errorCode: s.error_code,
        auditVerdict: s.audit_verdict,
        rawResponse: s.raw_response,
      })),
    };
  }

  async listGroupRuns(groupId: string): Promise<AgentRunDto[]> {
    const groupExists = await this.pool.query('SELECT 1 FROM groups WHERE id = $1', [groupId]);
    if (groupExists.rowCount === 0) {
      throw Errors.notFound('GROUP_NOT_FOUND', `Group ${groupId} not found`);
    }

    const res = await this.pool.query<{
      id: string;
      group_id: string;
      status: AgentRunStatus;
      end_reason: AgentRunEndReason | null;
      summary: string | null;
    }>(
      `SELECT id, group_id, status, end_reason, summary
       FROM agent_runs
       WHERE group_id = $1
       ORDER BY created_at DESC
       LIMIT 50`,
      [groupId],
    );

    return res.rows.map((r) => ({
      id: r.id,
      groupId: r.group_id,
      status: r.status,
      endReason: r.status === 'running' ? null : r.end_reason,
      summary: r.summary,
    }));
  }

  async handleExternalMessage(msg: {
    groupId: string;
    msgId: string;
    senderPlatformUserId: string;
    text: string;
    sentAt: string;
  }): Promise<void> {
    if (this.stopped) return;

    const groupRes = await this.pool.query<{ status: string; agent_enabled: boolean }>(
      'SELECT status, agent_enabled FROM groups WHERE id = $1',
      [msg.groupId],
    );
    const group = groupRes.rows[0];
    if (!group || group.status !== 'active' || !group.agent_enabled) {
      return;
    }

    await this.pool.query(
      `INSERT INTO agent_pending_messages (group_id, msg_id, sender_platform_user_id, text, sent_at)
       VALUES ($1, $2, $3, $4, $5::timestamptz)
       ON CONFLICT (group_id, msg_id) DO NOTHING`,
      [msg.groupId, msg.msgId, msg.senderPlatformUserId, msg.text, msg.sentAt],
    );

    await this.tryStartRunForGroup(msg.groupId);
  }

  async resumeRunningRuns(): Promise<void> {
    if (this.stopped) return;
    const res = await this.pool.query<{ id: string }>(
      "SELECT id FROM agent_runs WHERE status = 'running' ORDER BY created_at ASC",
    );
    for (const row of res.rows) {
      this.launchRunLoop(row.id);
    }

    // Also start runs for any groups with unclaimed pending messages and no running run
    const pendingGroups = await this.pool.query<{ group_id: string }>(
      `SELECT DISTINCT p.group_id
       FROM agent_pending_messages p
       JOIN groups g ON g.id = p.group_id
       WHERE p.claimed_by_run_id IS NULL
         AND g.status = 'active'
         AND g.agent_enabled = TRUE`,
    );
    for (const row of pendingGroups.rows) {
      await this.tryStartRunForGroup(row.group_id);
    }
  }

  /**
   * Multi-instance safe run creation: guarded by PostgreSQL unique partial index
   * `uq_agent_runs_one_running_per_group` on `(group_id) WHERE status = 'running'`.
   */
  async tryStartRunForGroup(groupId: string): Promise<string | null> {
    if (this.stopped) return null;

    let created: { runId: string; ev: WsEventFrame } | null = null;
    try {
      created = await withTransaction(this.pool, async (client) => {
        const groupRes = await client.query<{
          status: string;
          agent_enabled: boolean;
          auto_kick_enabled: boolean;
        }>(
          'SELECT status, agent_enabled, auto_kick_enabled FROM groups WHERE id = $1 FOR SHARE',
          [groupId],
        );
        const group = groupRes.rows[0];
        if (!group || group.status !== 'active' || !group.agent_enabled) {
          return null;
        }

        const pendingRes = await client.query<{
          id: string;
          msg_id: string;
          sender_platform_user_id: string;
          text: string;
          sent_at: Date;
        }>(
          `SELECT id, msg_id, sender_platform_user_id, text, sent_at
           FROM agent_pending_messages
           WHERE group_id = $1 AND claimed_by_run_id IS NULL
           ORDER BY sent_at ASC, id ASC
           FOR UPDATE SKIP LOCKED`,
          [groupId],
        );
        if (pendingRes.rows.length === 0) {
          return null;
        }

        const ownAccs = await client.query<{ platform_user_id: string }>(
          'SELECT platform_user_id FROM accounts WHERE platform_user_id IS NOT NULL ORDER BY id ASC',
        );

        const triggerContext = {
          groupId,
          triggerMessages: pendingRes.rows.map((m) => ({
            msgId: m.msg_id,
            senderPlatformUserId: m.sender_platform_user_id,
            text: m.text,
            sentAt: m.sent_at.toISOString(),
          })),
          policy: { autoKickEnabled: group.auto_kick_enabled },
          ownPlatformUserIds: ownAccs.rows.map((a) => a.platform_user_id),
        };

        const runId = `arun_${randomUUID()}`;
        const initialHistory = [
          {
            role: 'user' as const,
            content: [{ type: 'text', text: JSON.stringify(triggerContext) }],
          },
        ];

        await client.query(
          `INSERT INTO agent_runs (id, group_id, status, messages_history)
           VALUES ($1, $2, 'running', $3::jsonb)`,
          [runId, groupId, JSON.stringify(initialHistory)],
        );

        const pendingIds = pendingRes.rows.map((r) => r.id);
        await client.query(
          'UPDATE agent_pending_messages SET claimed_by_run_id = $1 WHERE id = ANY($2::bigint[])',
          [runId, pendingIds],
        );

        const ev = await recordEvent(client, 'agent_run', {
          runId,
          groupId,
          status: 'running',
          endReason: null,
        });

        return { runId, ev };
      });
    } catch (err) {
      // Unique violation 23505 means another instance/worker already started a running run for this group!
      const pgCode = (err as { code?: string })?.code;
      if (pgCode === '23505') {
        return null;
      }
      throw err;
    }

    if (!created) return null;

    this.eventBus.publish(created.ev);
    this.launchRunLoop(created.runId);
    return created.runId;
  }

  private launchRunLoop(runId: string): void {
    if (this.activeRunIds.has(runId) || this.stopped) return;
    this.activeRunIds.add(runId);

    const promise = this.executeRun(runId)
      .catch(() => {})
      .finally(() => {
        this.activeRunIds.delete(runId);
        this.activePromises.delete(promise);
      });
    this.activePromises.add(promise);
  }

  private async finishRun(params: {
    runId: string;
    groupId: string;
    status: Exclude<AgentRunStatus, 'running'>;
    endReason: AgentRunEndReason;
    summary?: string | null;
    elapsedActiveMs: number;
  }): Promise<void> {
    const ev = await withTransaction(this.pool, async (client) => {
      await client.query(
        `UPDATE agent_runs
         SET status = $2,
             end_reason = $3,
             summary = COALESCE($4, summary),
             elapsed_active_ms = $5,
             updated_at = NOW()
         WHERE id = $1 AND status = 'running'`,
        [
          params.runId,
          params.status,
          params.endReason,
          params.summary ?? null,
          Math.max(0, Math.round(params.elapsedActiveMs)),
        ],
      );
      return recordEvent(client, 'agent_run', {
        runId: params.runId,
        groupId: params.groupId,
        status: params.status,
        endReason: params.endReason,
      });
    });

    this.eventBus.publish(ev);

    // Immediately trigger next run if pending messages accumulated while this run was active
    if (!this.stopped) {
      void this.tryStartRunForGroup(params.groupId).catch(() => {});
    }
  }

  private async recordStep(params: {
    runId: string;
    stepIndex: number;
    kind: AgentStepKind;
    toolUseId?: string | null;
    name?: string | null;
    input?: Record<string, unknown> | null;
    resultSummary?: string | null;
    isError?: boolean;
    errorCode?: string | null;
    auditVerdict?: string | null;
    rawResponse?: string | null;
  }): Promise<void> {
    await this.pool.query(
      `INSERT INTO agent_run_steps (
         run_id, step_index, kind, tool_use_id, name, input,
         result_summary, is_error, error_code, audit_verdict, raw_response
       )
       VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7, $8, $9, $10, $11)`,
      [
        params.runId,
        params.stepIndex,
        params.kind,
        params.toolUseId ?? null,
        params.name ?? null,
        params.input ? JSON.stringify(params.input) : null,
        params.resultSummary !== undefined && params.resultSummary !== null
          ? truncateChars(params.resultSummary, MAX_SUMMARY_CHARS)
          : null,
        params.isError ?? false,
        params.errorCode ?? null,
        params.auditVerdict ?? null,
        params.rawResponse !== undefined && params.rawResponse !== null
          ? truncateUtf8(params.rawResponse, MAX_RAW_RESPONSE_BYTES)
          : null,
      ],
    );
  }

  private async saveRunCheckpoint(run: {
    id: string;
    messagesHistory: Array<{ role: 'user' | 'assistant'; content: Array<Record<string, unknown>> }>;
    stepCount: number;
    consecutiveProtocolErrors: number;
    elapsedActiveMs: number;
    usedToolUseIds: string[];
    repeatedGetRecentCount: number;
    lastGetRecentLimit: number | null;
  }): Promise<void> {
    await this.pool.query(
      `UPDATE agent_runs
       SET messages_history = $2::jsonb,
           step_count = $3,
           consecutive_protocol_errors = $4,
           elapsed_active_ms = $5,
           used_tool_use_ids = $6::jsonb,
           repeated_get_recent_count = $7,
           last_get_recent_limit = $8,
           updated_at = NOW()
       WHERE id = $1`,
      [
        run.id,
        JSON.stringify(run.messagesHistory),
        run.stepCount,
        run.consecutiveProtocolErrors,
        Math.max(0, Math.round(run.elapsedActiveMs)),
        JSON.stringify(run.usedToolUseIds),
        run.repeatedGetRecentCount,
        run.lastGetRecentLimit,
      ],
    );
  }

  private async executeRun(runId: string): Promise<void> {
    const loadRes = await this.pool.query<AgentRunRow>(
      `SELECT id, group_id, status, end_reason, summary, messages_history,
              step_count, consecutive_protocol_errors, elapsed_active_ms,
              used_tool_use_ids, repeated_get_recent_count, last_get_recent_limit
       FROM agent_runs
       WHERE id = $1`,
      [runId],
    );
    const row = loadRes.rows[0];
    if (!row || row.status !== 'running') return;

    const groupId = row.group_id;
    const baseElapsedMs = Number(row.elapsed_active_ms ?? 0);
    const sessionStartMs = Date.now();
    const getActiveMs = () => baseElapsedMs + (Date.now() - sessionStartMs);

    const messagesHistory = Array.isArray(row.messages_history) ? [...row.messages_history] : [];
    let stepCount = row.step_count;
    let consecutiveProtocolErrors = row.consecutive_protocol_errors;
    const usedToolUseIds = Array.isArray(row.used_tool_use_ids) ? [...row.used_tool_use_ids] : [];
    let repeatedGetRecentCount = row.repeated_get_recent_count;
    let lastGetRecentLimit = row.last_get_recent_limit;

    while (!this.stopped) {
      // Check wall-clock budget (60s active, excluding downtime)
      if (getActiveMs() >= this.wallClockLimitMs) {
        await this.finishRun({
          runId,
          groupId,
          status: 'failed',
          endReason: 'wall_clock',
          elapsedActiveMs: getActiveMs(),
        });
        return;
      }

      // Check step budget (max 12)
      if (stepCount >= MAX_STEPS) {
        await this.finishRun({
          runId,
          groupId,
          status: 'failed',
          endReason: 'budget_exhausted',
          elapsedActiveMs: getActiveMs(),
        });
        return;
      }

      // Check external cancellation (group unreachable or agentEnabled turned off)
      const groupCheck = await this.pool.query<{
        status: string;
        agent_enabled: boolean;
        auto_kick_enabled: boolean;
        gateway_group_id: string;
      }>(
        'SELECT status, agent_enabled, auto_kick_enabled, gateway_group_id FROM groups WHERE id = $1',
        [groupId],
      );
      const grp = groupCheck.rows[0];
      if (!grp || grp.status !== 'active' || !grp.agent_enabled) {
        await this.finishRun({
          runId,
          groupId,
          status: 'cancelled',
          endReason: 'cancelled',
          elapsedActiveMs: getActiveMs(),
        });
        return;
      }

      // Perform one /agent/turn round-trip
      stepCount += 1;
      const turnRes = await this.callAgentTurn(runId, messagesHistory);

      if (turnRes.kind === 'timeout') {
        consecutiveProtocolErrors += 1;
        await this.recordStep({
          runId,
          stepIndex: stepCount,
          kind: 'protocol_error',
          isError: true,
          errorCode: 'TURN_TIMEOUT',
          resultSummary: 'Agent turn timed out',
          rawResponse: '',
        });
        messagesHistory.push({
          role: 'user',
          content: [{ type: 'text', text: 'PROTOCOL_ERROR TURN_TIMEOUT: Agent turn timed out; please respond promptly.' }],
        });
        await this.saveRunCheckpoint({
          id: runId,
          messagesHistory,
          stepCount,
          consecutiveProtocolErrors,
          elapsedActiveMs: getActiveMs(),
          usedToolUseIds,
          repeatedGetRecentCount,
          lastGetRecentLimit,
        });

        if (consecutiveProtocolErrors >= MAX_CONSECUTIVE_PROTOCOL_ERRORS) {
          await this.finishRun({
            runId,
            groupId,
            status: 'failed',
            endReason: 'protocol_errors',
            elapsedActiveMs: getActiveMs(),
          });
          return;
        }
        continue;
      }

      if (turnRes.kind === 'bad_json') {
        consecutiveProtocolErrors += 1;
        await this.recordStep({
          runId,
          stepIndex: stepCount,
          kind: 'protocol_error',
          isError: true,
          errorCode: 'BAD_JSON',
          resultSummary: turnRes.reason,
          rawResponse: turnRes.rawResponse,
        });
        messagesHistory.push({
          role: 'user',
          content: [
            {
              type: 'text',
              text: `PROTOCOL_ERROR BAD_JSON: ${turnRes.reason}`,
            },
          ],
        });
        await this.saveRunCheckpoint({
          id: runId,
          messagesHistory,
          stepCount,
          consecutiveProtocolErrors,
          elapsedActiveMs: getActiveMs(),
          usedToolUseIds,
          repeatedGetRecentCount,
          lastGetRecentLimit,
        });

        if (consecutiveProtocolErrors >= MAX_CONSECUTIVE_PROTOCOL_ERRORS) {
          await this.finishRun({
            runId,
            groupId,
            status: 'failed',
            endReason: 'protocol_errors',
            elapsedActiveMs: getActiveMs(),
          });
          return;
        }
        continue;
      }

      // Handle end_turn
      if (turnRes.kind === 'end_turn') {
        consecutiveProtocolErrors = 0;
        await this.recordStep({
          runId,
          stepIndex: stepCount,
          kind: 'final',
          resultSummary: turnRes.text,
          rawResponse: turnRes.rawResponse,
        });
        await this.saveRunCheckpoint({
          id: runId,
          messagesHistory,
          stepCount,
          consecutiveProtocolErrors,
          elapsedActiveMs: getActiveMs(),
          usedToolUseIds,
          repeatedGetRecentCount,
          lastGetRecentLimit,
        });
        await this.finishRun({
          runId,
          groupId,
          status: 'finished',
          endReason: 'final',
          summary: turnRes.text,
          elapsedActiveMs: getActiveMs(),
        });
        return;
      }

      // Handle tool_use
      const { toolUseId, name, input, rawResponse } = turnRes;

      // Duplicate tool_use.id -> protocol error (do NOT append assistant block)
      if (usedToolUseIds.includes(toolUseId)) {
        consecutiveProtocolErrors += 1;
        await this.recordStep({
          runId,
          stepIndex: stepCount,
          kind: 'protocol_error',
          isError: true,
          errorCode: 'DUPLICATE_TOOL_USE_ID',
          resultSummary: `Duplicate tool_use.id "${toolUseId}"`,
          rawResponse,
        });
        messagesHistory.push({
          role: 'user',
          content: [
            {
              type: 'text',
              text: `PROTOCOL_ERROR DUPLICATE_TOOL_USE_ID: tool_use.id "${toolUseId}" was already used; generate a fresh id.`,
            },
          ],
        });
        await this.saveRunCheckpoint({
          id: runId,
          messagesHistory,
          stepCount,
          consecutiveProtocolErrors,
          elapsedActiveMs: getActiveMs(),
          usedToolUseIds,
          repeatedGetRecentCount,
          lastGetRecentLimit,
        });

        if (consecutiveProtocolErrors >= MAX_CONSECUTIVE_PROTOCOL_ERRORS) {
          await this.finishRun({
            runId,
            groupId,
            status: 'failed',
            endReason: 'protocol_errors',
            elapsedActiveMs: getActiveMs(),
          });
          return;
        }
        continue;
      }

      // Valid response resets consecutive protocol error counter
      consecutiveProtocolErrors = 0;
      usedToolUseIds.push(toolUseId);

      // Append assistant tool_use block
      messagesHistory.push({
        role: 'assistant',
        content: [{ type: 'tool_use', id: toolUseId, name, input }],
      });

      // Validate tool name & schema
      const knownToolNames = new Set(AGENT_TOOLS.map((t) => t.name));
      if (!knownToolNames.has(name as (typeof AGENT_TOOLS)[number]['name'])) {
        const errContent = makeToolErrorJson(
          'UNKNOWN_TOOL',
          `Unknown tool "${name}"`,
          'Use one of: get_recent_messages, send_message, kick_user, finish',
        );
        await this.recordStep({
          runId,
          stepIndex: stepCount,
          kind: 'tool_use',
          toolUseId,
          name,
          input,
          resultSummary: errContent,
          isError: true,
          errorCode: 'UNKNOWN_TOOL',
          rawResponse,
        });
        messagesHistory.push({
          role: 'user',
          content: [{ type: 'tool_result', tool_use_id: toolUseId, is_error: true, content: errContent }],
        });
        await this.saveRunCheckpoint({
          id: runId,
          messagesHistory,
          stepCount,
          consecutiveProtocolErrors,
          elapsedActiveMs: getActiveMs(),
          usedToolUseIds,
          repeatedGetRecentCount,
          lastGetRecentLimit,
        });
        continue;
      }

      // Execute tool
      if (name === 'finish') {
        const parsed = FinishInputSchema.safeParse(input);
        if (!parsed.success) {
          const errContent = makeToolErrorJson('INVALID_INPUT', parsed.error.message);
          await this.recordStep({
            runId,
            stepIndex: stepCount,
            kind: 'tool_use',
            toolUseId,
            name,
            input,
            resultSummary: errContent,
            isError: true,
            errorCode: 'INVALID_INPUT',
            rawResponse,
          });
          messagesHistory.push({
            role: 'user',
            content: [{ type: 'tool_result', tool_use_id: toolUseId, is_error: true, content: errContent }],
          });
          await this.saveRunCheckpoint({
            id: runId,
            messagesHistory,
            stepCount,
            consecutiveProtocolErrors,
            elapsedActiveMs: getActiveMs(),
            usedToolUseIds,
            repeatedGetRecentCount,
            lastGetRecentLimit,
          });
          continue;
        }

        await this.recordStep({
          runId,
          stepIndex: stepCount,
          kind: 'final',
          toolUseId,
          name: 'finish',
          input,
          resultSummary: JSON.stringify({ ok: true }),
          rawResponse,
        });
        await this.saveRunCheckpoint({
          id: runId,
          messagesHistory,
          stepCount,
          consecutiveProtocolErrors,
          elapsedActiveMs: getActiveMs(),
          usedToolUseIds,
          repeatedGetRecentCount,
          lastGetRecentLimit,
        });
        await this.finishRun({
          runId,
          groupId,
          status: 'finished',
          endReason: 'final',
          summary: parsed.data.summary,
          elapsedActiveMs: getActiveMs(),
        });
        return;
      }

      if (name === 'get_recent_messages') {
        const parsed = GetRecentInputSchema.safeParse(input);
        if (!parsed.success) {
          const errContent = makeToolErrorJson('INVALID_INPUT', parsed.error.message);
          await this.recordStep({
            runId,
            stepIndex: stepCount,
            kind: 'tool_use',
            toolUseId,
            name,
            input,
            resultSummary: errContent,
            isError: true,
            errorCode: 'INVALID_INPUT',
            rawResponse,
          });
          messagesHistory.push({
            role: 'user',
            content: [{ type: 'tool_result', tool_use_id: toolUseId, is_error: true, content: errContent }],
          });
          await this.saveRunCheckpoint({
            id: runId,
            messagesHistory,
            stepCount,
            consecutiveProtocolErrors,
            elapsedActiveMs: getActiveMs(),
            usedToolUseIds,
            repeatedGetRecentCount,
            lastGetRecentLimit,
          });
          continue;
        }

        const clampedLimit = Math.min(Math.max(Math.floor(parsed.data.limit), 1), 50);
        if (lastGetRecentLimit === clampedLimit) {
          repeatedGetRecentCount += 1;
        } else {
          lastGetRecentLimit = clampedLimit;
          repeatedGetRecentCount = 1;
        }

        const resultJson = await this.executeGetRecentMessages(
          groupId,
          clampedLimit,
          repeatedGetRecentCount >= 3,
        );
        await this.recordStep({
          runId,
          stepIndex: stepCount,
          kind: 'tool_use',
          toolUseId,
          name,
          input,
          resultSummary: resultJson,
          rawResponse,
        });
        messagesHistory.push({
          role: 'user',
          content: [{ type: 'tool_result', tool_use_id: toolUseId, content: resultJson }],
        });
        await this.saveRunCheckpoint({
          id: runId,
          messagesHistory,
          stepCount,
          consecutiveProtocolErrors,
          elapsedActiveMs: getActiveMs(),
          usedToolUseIds,
          repeatedGetRecentCount,
          lastGetRecentLimit,
        });
        continue;
      }

      // Reset repeated get_recent_messages counter when another tool is called
      repeatedGetRecentCount = 0;
      lastGetRecentLimit = null;

      if (name === 'send_message') {
        const parsed = SendMessageInputSchema.safeParse(input);
        if (!parsed.success) {
          const errContent = makeToolErrorJson('INVALID_INPUT', parsed.error.message);
          await this.recordStep({
            runId,
            stepIndex: stepCount,
            kind: 'tool_use',
            toolUseId,
            name,
            input,
            resultSummary: errContent,
            isError: true,
            errorCode: 'INVALID_INPUT',
            rawResponse,
          });
          messagesHistory.push({
            role: 'user',
            content: [{ type: 'tool_result', tool_use_id: toolUseId, is_error: true, content: errContent }],
          });
          await this.saveRunCheckpoint({
            id: runId,
            messagesHistory,
            stepCount,
            consecutiveProtocolErrors,
            elapsedActiveMs: getActiveMs(),
            usedToolUseIds,
            repeatedGetRecentCount,
            lastGetRecentLimit,
          });
          continue;
        }

        const sendOutcome = await this.executeSendMessageTool({
          runId,
          groupId,
          toolUseId,
          text: parsed.data.text,
          idempotencyKey: parsed.data.idempotency_key,
          getActiveMs,
        });

        if (sendOutcome.blocked) {
          await this.recordStep({
            runId,
            stepIndex: stepCount,
            kind: 'tool_use',
            toolUseId,
            name,
            input,
            resultSummary: 'Audit service failed 3 times; run blocked',
            isError: true,
            errorCode: 'AUDIT_BLOCKED',
            auditVerdict: null,
            rawResponse,
          });
          await this.saveRunCheckpoint({
            id: runId,
            messagesHistory,
            stepCount,
            consecutiveProtocolErrors,
            elapsedActiveMs: getActiveMs(),
            usedToolUseIds,
            repeatedGetRecentCount,
            lastGetRecentLimit,
          });
          await this.finishRun({
            runId,
            groupId,
            status: 'blocked',
            endReason: 'audit_blocked',
            elapsedActiveMs: getActiveMs(),
          });
          return;
        }

        await this.recordStep({
          runId,
          stepIndex: stepCount,
          kind: 'tool_use',
          toolUseId,
          name,
          input,
          resultSummary: sendOutcome.content,
          isError: sendOutcome.isError,
          errorCode: sendOutcome.errorCode ?? null,
          auditVerdict: sendOutcome.auditVerdict ?? null,
          rawResponse,
        });
        messagesHistory.push({
          role: 'user',
          content: [
            sendOutcome.isError
              ? { type: 'tool_result', tool_use_id: toolUseId, is_error: true, content: sendOutcome.content }
              : { type: 'tool_result', tool_use_id: toolUseId, content: sendOutcome.content },
          ],
        });
        await this.saveRunCheckpoint({
          id: runId,
          messagesHistory,
          stepCount,
          consecutiveProtocolErrors,
          elapsedActiveMs: getActiveMs(),
          usedToolUseIds,
          repeatedGetRecentCount,
          lastGetRecentLimit,
        });
        continue;
      }

      if (name === 'kick_user') {
        const parsed = KickUserInputSchema.safeParse(input);
        if (!parsed.success) {
          const errContent = makeToolErrorJson('INVALID_INPUT', parsed.error.message);
          await this.recordStep({
            runId,
            stepIndex: stepCount,
            kind: 'tool_use',
            toolUseId,
            name,
            input,
            resultSummary: errContent,
            isError: true,
            errorCode: 'INVALID_INPUT',
            rawResponse,
          });
          messagesHistory.push({
            role: 'user',
            content: [{ type: 'tool_result', tool_use_id: toolUseId, is_error: true, content: errContent }],
          });
          await this.saveRunCheckpoint({
            id: runId,
            messagesHistory,
            stepCount,
            consecutiveProtocolErrors,
            elapsedActiveMs: getActiveMs(),
            usedToolUseIds,
            repeatedGetRecentCount,
            lastGetRecentLimit,
          });
          continue;
        }

        const kickOutcome = await this.executeKickUserTool({
          runId,
          groupId,
          gatewayGroupId: grp.gateway_group_id,
          autoKickEnabled: grp.auto_kick_enabled,
          toolUseId,
          platformUserId: parsed.data.platform_user_id,
          reason: parsed.data.reason,
          getActiveMs,
        });

        if (kickOutcome.blocked) {
          await this.recordStep({
            runId,
            stepIndex: stepCount,
            kind: 'tool_use',
            toolUseId,
            name,
            input,
            resultSummary: 'Audit service failed 3 times; run blocked',
            isError: true,
            errorCode: 'AUDIT_BLOCKED',
            auditVerdict: null,
            rawResponse,
          });
          await this.saveRunCheckpoint({
            id: runId,
            messagesHistory,
            stepCount,
            consecutiveProtocolErrors,
            elapsedActiveMs: getActiveMs(),
            usedToolUseIds,
            repeatedGetRecentCount,
            lastGetRecentLimit,
          });
          await this.finishRun({
            runId,
            groupId,
            status: 'blocked',
            endReason: 'audit_blocked',
            elapsedActiveMs: getActiveMs(),
          });
          return;
        }

        await this.recordStep({
          runId,
          stepIndex: stepCount,
          kind: 'tool_use',
          toolUseId,
          name,
          input,
          resultSummary: kickOutcome.content,
          isError: kickOutcome.isError,
          errorCode: kickOutcome.errorCode ?? null,
          auditVerdict: kickOutcome.auditVerdict ?? null,
          rawResponse,
        });
        messagesHistory.push({
          role: 'user',
          content: [
            kickOutcome.isError
              ? { type: 'tool_result', tool_use_id: toolUseId, is_error: true, content: kickOutcome.content }
              : { type: 'tool_result', tool_use_id: toolUseId, content: kickOutcome.content },
          ],
        });
        await this.saveRunCheckpoint({
          id: runId,
          messagesHistory,
          stepCount,
          consecutiveProtocolErrors,
          elapsedActiveMs: getActiveMs(),
          usedToolUseIds,
          repeatedGetRecentCount,
          lastGetRecentLimit,
        });
      }
    }
  }

  private async callAgentTurn(
    runId: string,
    messages: Array<{ role: 'user' | 'assistant'; content: Array<Record<string, unknown>> }>,
  ): Promise<
    | { kind: 'timeout' }
    | { kind: 'bad_json'; reason: string; rawResponse: string }
    | { kind: 'end_turn'; text: string; rawResponse: string }
    | {
        kind: 'tool_use';
        toolUseId: string;
        name: string;
        input: Record<string, unknown>;
        rawResponse: string;
      }
  > {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), this.turnTimeoutMs);
    let rawBody = '';
    try {
      const res = await fetch(`${this.agentUrl}/agent/turn`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          runId,
          tools: AGENT_TOOLS,
          messages,
        }),
        signal: controller.signal,
      });

      rawBody = await res.text();
      if (!res.ok) {
        return {
          kind: 'bad_json',
          reason: `Agent turn returned HTTP ${res.status}`,
          rawResponse: rawBody,
        };
      }

      // Strictly parse JSON (markdown fences or leading/trailing prose will fail JSON.parse)
      let parsed: unknown;
      try {
        parsed = JSON.parse(rawBody);
      } catch {
        return {
          kind: 'bad_json',
          reason: 'Response body is not valid JSON',
          rawResponse: rawBody,
        };
      }

      if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
        return {
          kind: 'bad_json',
          reason: 'Response JSON must be an object',
          rawResponse: rawBody,
        };
      }

      const obj = parsed as Record<string, unknown>;
      const stopReason = obj.stop_reason;
      const content = obj.content;
      if (
        (stopReason !== 'tool_use' && stopReason !== 'end_turn') ||
        !Array.isArray(content) ||
        content.length !== 1 ||
        !content[0] ||
        typeof content[0] !== 'object'
      ) {
        return {
          kind: 'bad_json',
          reason: 'Response must include stop_reason and content array of length 1',
          rawResponse: rawBody,
        };
      }

      const block = content[0] as Record<string, unknown>;
      if (stopReason === 'end_turn') {
        if (block.type !== 'text' || typeof block.text !== 'string') {
          return {
            kind: 'bad_json',
            reason: 'end_turn requires a single text content block',
            rawResponse: rawBody,
          };
        }
        return { kind: 'end_turn', text: block.text, rawResponse: rawBody };
      }

      // tool_use
      if (
        block.type !== 'tool_use' ||
        typeof block.id !== 'string' ||
        block.id.length === 0 ||
        typeof block.name !== 'string' ||
        block.name.length === 0 ||
        !block.input ||
        typeof block.input !== 'object' ||
        Array.isArray(block.input)
      ) {
        return {
          kind: 'bad_json',
          reason: 'tool_use requires a single tool_use block with id, name, and object input',
          rawResponse: rawBody,
        };
      }

      return {
        kind: 'tool_use',
        toolUseId: block.id,
        name: block.name,
        input: block.input as Record<string, unknown>,
        rawResponse: rawBody,
      };
    } catch (err) {
      if (err instanceof Error && err.name === 'AbortError') {
        return { kind: 'timeout' };
      }
      return {
        kind: 'bad_json',
        reason: err instanceof Error ? err.message : 'Agent turn request failed',
        rawResponse: rawBody,
      };
    } finally {
      clearTimeout(timer);
    }
  }

  private async callAuditWithRetries(
    text: string,
    groupId: string,
    getActiveMs: () => number,
  ): Promise<{ ok: true; verdict: 'pass' | 'fail'; reason: string } | { ok: false }> {
    for (let attempt = 1; attempt <= 3; attempt += 1) {
      if (getActiveMs() >= this.wallClockLimitMs) {
        return { ok: false };
      }
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), this.auditTimeoutMs);
      try {
        const res = await fetch(`${this.agentUrl}/agent/audit`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ text, groupId }),
          signal: controller.signal,
        });
        const raw = await res.text();
        if (res.ok) {
          const parsed = JSON.parse(raw) as Record<string, unknown>;
          if (parsed && (parsed.verdict === 'pass' || parsed.verdict === 'fail')) {
            return {
              ok: true,
              verdict: parsed.verdict,
              reason: typeof parsed.reason === 'string' ? parsed.reason : '',
            };
          }
        }
      } catch {
        // Retry up to 3 times
      } finally {
        clearTimeout(timer);
      }
      if (attempt < 3) {
        await sleep(100);
      }
    }
    return { ok: false };
  }

  private async executeGetRecentMessages(
    groupId: string,
    limit: number,
    repeatWarning: boolean,
  ): Promise<string> {
    const res = await this.pool.query<{
      msg_id: string | null;
      client_msg_id: string | null;
      sender_platform_user_id: string;
      is_own: boolean;
      text: string;
      sent_at: Date;
    }>(
      `SELECT msg_id, client_msg_id, sender_platform_user_id, is_own, text, sent_at
       FROM messages
       WHERE group_id = $1
       ORDER BY sent_at DESC, id DESC
       LIMIT $2`,
      [groupId, limit],
    );

    let truncated = false;
    const messages = res.rows.reverse().map((r) => {
      let text = r.text;
      if (text.length > MAX_SINGLE_MSG_CHARS) {
        text = text.slice(0, MAX_SINGLE_MSG_CHARS);
        truncated = true;
      }
      return {
        msgId: r.msg_id ?? r.client_msg_id ?? '',
        senderPlatformUserId: r.sender_platform_user_id,
        isOwn: r.is_own,
        text,
        sentAt: r.sent_at.toISOString(),
      };
    });

    const buildPayload = (items: typeof messages, isTruncated: boolean) => {
      const obj: Record<string, unknown> = { messages: items, truncated: isTruncated };
      if (repeatWarning) {
        obj.hint = 'You already fetched these exact recent messages repeatedly; proceed to reply or finish.';
      }
      return JSON.stringify(obj);
    };

    // Enforce <= 8KB tool_result content
    let serialized = buildPayload(messages, truncated);
    while (Buffer.byteLength(serialized, 'utf8') > MAX_TOOL_RESULT_BYTES && messages.length > 0) {
      messages.shift();
      truncated = true;
      serialized = buildPayload(messages, truncated);
    }
    return serialized;
  }

  private async executeSendMessageTool(params: {
    runId: string;
    groupId: string;
    toolUseId: string;
    text: string;
    idempotencyKey: string;
    getActiveMs: () => number;
  }): Promise<{
    blocked?: boolean;
    isError: boolean;
    errorCode?: string;
    auditVerdict?: string | null;
    content: string;
  }> {
    const { runId, groupId, text, idempotencyKey, getActiveMs } = params;

    // 1. Idempotency check FIRST (A5 #7 & S5): no re-audit, no re-send
    const existingKey = await this.pool.query<{ client_msg_id: string }>(
      'SELECT client_msg_id FROM agent_idempotency_keys WHERE run_id = $1 AND idempotency_key = $2',
      [runId, idempotencyKey],
    );

    let clientMsgId: string;
    let auditVerdict: string | null = null;

    if (existingKey.rows[0]) {
      clientMsgId = existingKey.rows[0].client_msg_id;
      // Trigger quick reconciliation if still unknown
      await this.messageService.reconcileUnknownMessages().catch(() => {});
    } else {
      // 2. Audit before sending (A5 #4)
      const audit = await this.callAuditWithRetries(text, groupId, getActiveMs);
      if (!audit.ok) {
        return { blocked: true, isError: true, errorCode: 'AUDIT_BLOCKED', content: '' };
      }
      auditVerdict = audit.verdict;
      if (audit.verdict === 'fail') {
        return {
          isError: true,
          errorCode: 'AUDIT_REJECTED',
          auditVerdict: 'fail',
          content: makeToolErrorJson('AUDIT_REJECTED', audit.reason || 'Message rejected by audit'),
        };
      }

      // 3. Pick an online service account in this group (A5 #5)
      const accRes = await this.pool.query<{ account_id: string }>(
        `SELECT gm.account_id
         FROM group_members gm
         JOIN accounts a ON a.id = gm.account_id
         WHERE gm.group_id = $1
           AND gm.account_id IS NOT NULL
           AND a.status = 'online'
         ORDER BY CASE gm.role WHEN 'admin' THEN 0 WHEN 'creator' THEN 1 ELSE 2 END, gm.account_id ASC
         LIMIT 1`,
        [groupId],
      );
      const accountId = accRes.rows[0]?.account_id;
      if (!accountId) {
        return {
          isError: true,
          errorCode: 'NO_AVAILABLE_ACCOUNT',
          auditVerdict,
          content: makeToolErrorJson('NO_AVAILABLE_ACCOUNT', 'No online service account in this group'),
        };
      }

      // 4. Record idempotency key & enqueue send
      clientMsgId = randomUUID();
      await this.pool.query(
        `INSERT INTO agent_idempotency_keys (run_id, idempotency_key, client_msg_id)
         VALUES ($1, $2, $3)
         ON CONFLICT (run_id, idempotency_key) DO NOTHING`,
        [runId, idempotencyKey, clientMsgId],
      );

      try {
        await this.messageService.enqueueSend({ groupId, accountId, text, clientMsgId });
      } catch (err) {
        const code = err instanceof Error && 'code' in err ? String((err as { code: string }).code) : 'SEND_FAILED';
        const mapped = code === 'GROUP_UNREACHABLE' ? 'GROUP_UNREACHABLE' : 'SEND_FAILED';
        return {
          isError: true,
          errorCode: mapped,
          auditVerdict,
          content: makeToolErrorJson(mapped, err instanceof Error ? err.message : 'Failed to enqueue message'),
        };
      }
    }

    // 5. Wait up to sendWaitMs (default 5s) for accepted / sent / failed
    const deadline = Date.now() + this.sendWaitMs;
    while (Date.now() < deadline) {
      const msg = await this.messageService.getMessageByClientMsgId(clientMsgId);
      if (!msg) break;

      if (msg.deliveryStatus === 'accepted' || msg.deliveryStatus === 'sent') {
        return {
          isError: false,
          auditVerdict,
          content: JSON.stringify({ clientMsgId, deliveryStatus: msg.deliveryStatus }),
        };
      }

      if (msg.deliveryStatus === 'failed' || msg.deliveryStatus === 'cancelled') {
        const isGroupUnreachable =
          msg.failCode === 'GROUP_WRITE_FORBIDDEN' || msg.failCode === 'GROUP_UNREACHABLE';
        const code = isGroupUnreachable ? 'GROUP_UNREACHABLE' : 'SEND_FAILED';
        return {
          isError: true,
          errorCode: code,
          auditVerdict,
          content: makeToolErrorJson(code, `Message delivery failed (${msg.failCode ?? 'unknown'})`),
        };
      }

      await sleep(50);
    }

    return {
      isError: true,
      errorCode: 'SEND_TIMEOUT',
      auditVerdict,
      content: makeToolErrorJson(
        'SEND_TIMEOUT',
        'Message delivery could not be confirmed within 5 seconds',
        'You may retry with the same idempotency_key to check its status without double-sending.',
      ),
    };
  }

  private async executeKickUserTool(params: {
    runId: string;
    groupId: string;
    gatewayGroupId: string;
    autoKickEnabled: boolean;
    toolUseId: string;
    platformUserId: string;
    reason: string;
    getActiveMs: () => number;
  }): Promise<{
    blocked?: boolean;
    isError: boolean;
    errorCode?: string;
    auditVerdict?: string | null;
    content: string;
  }> {
    const {
      runId,
      groupId,
      gatewayGroupId,
      autoKickEnabled,
      toolUseId,
      platformUserId,
      reason,
      getActiveMs,
    } = params;

    // Crash-recovery idempotency check
    const prior = await this.pool.query<{
      result_content: string;
      is_error: boolean;
      error_code: string | null;
      audit_verdict: string | null;
    }>(
      'SELECT result_content, is_error, error_code, audit_verdict FROM agent_tool_executions WHERE run_id = $1 AND tool_use_id = $2',
      [runId, toolUseId],
    );
    if (prior.rows[0]) {
      return {
        isError: prior.rows[0].is_error,
        errorCode: prior.rows[0].error_code ?? undefined,
        auditVerdict: prior.rows[0].audit_verdict,
        content: prior.rows[0].result_content,
      };
    }

    // Policy check (A5 #6)
    if (!autoKickEnabled) {
      return {
        isError: true,
        errorCode: 'POLICY_DENIED',
        content: makeToolErrorJson('POLICY_DENIED', 'autoKickEnabled is disabled for this group'),
      };
    }

    // Audit (A5 #4)
    const auditText = JSON.stringify({
      action: 'kick',
      platform_user_id: platformUserId,
      reason,
    });
    const audit = await this.callAuditWithRetries(auditText, groupId, getActiveMs);
    if (!audit.ok) {
      return { blocked: true, isError: true, errorCode: 'AUDIT_BLOCKED', content: '' };
    }
    if (audit.verdict === 'fail') {
      return {
        isError: true,
        errorCode: 'AUDIT_REJECTED',
        auditVerdict: 'fail',
        content: makeToolErrorJson('AUDIT_REJECTED', audit.reason || 'Kick rejected by audit'),
      };
    }

    // Pick online creator or admin (A5 #5)
    const accRes = await this.pool.query<{ account_id: string }>(
      `SELECT gm.account_id
       FROM group_members gm
       JOIN accounts a ON a.id = gm.account_id
       WHERE gm.group_id = $1
         AND gm.account_id IS NOT NULL
         AND gm.role IN ('creator', 'admin')
         AND a.status = 'online'
       ORDER BY CASE gm.role WHEN 'admin' THEN 0 ELSE 1 END, gm.account_id ASC
       LIMIT 1`,
      [groupId],
    );
    const byAccountId = accRes.rows[0]?.account_id;
    if (!byAccountId) {
      return {
        isError: true,
        errorCode: 'NO_AVAILABLE_ACCOUNT',
        auditVerdict: 'pass',
        content: makeToolErrorJson('NO_AVAILABLE_ACCOUNT', 'No online creator/admin account available to kick'),
      };
    }

    let result: { isError: boolean; errorCode?: string; content: string };
    try {
      await this.gateway.kickMember(gatewayGroupId, {
        byAccountId,
        targetPlatformUserId: platformUserId,
      });
      await this.pool.query(
        'DELETE FROM group_members WHERE group_id = $1 AND platform_user_id = $2',
        [groupId, platformUserId],
      );
      result = { isError: false, content: JSON.stringify({ kicked: true }) };
    } catch (err) {
      if (err instanceof GatewayError) {
        if (err.code === 'OWNER_LEFT' || err.code === 'NO_PERMISSION') {
          result = {
            isError: true,
            errorCode: err.code,
            content: makeToolErrorJson(err.code, err.message),
          };
        } else if (err.code === 'NETWORK_TIMEOUT') {
          // Gateway guarantees convergence within 2 seconds; check members list
          await sleep(2100);
          try {
            const members = await this.gateway.getGroupMembers(gatewayGroupId);
            const stillThere = members.some((m) => m.platformUserId === platformUserId);
            if (!stillThere) {
              await this.pool.query(
                'DELETE FROM group_members WHERE group_id = $1 AND platform_user_id = $2',
                [groupId, platformUserId],
              );
              result = { isError: false, content: JSON.stringify({ kicked: true }) };
            } else {
              result = {
                isError: true,
                errorCode: 'SEND_TIMEOUT',
                content: makeToolErrorJson('SEND_TIMEOUT', 'Kick timed out and target is still in group'),
              };
            }
          } catch {
            result = {
              isError: true,
              errorCode: 'SEND_TIMEOUT',
              content: makeToolErrorJson('SEND_TIMEOUT', 'Kick timed out and status could not be verified'),
            };
          }
        } else {
          result = {
            isError: true,
            errorCode: 'SEND_FAILED',
            content: makeToolErrorJson('SEND_FAILED', err.message),
          };
        }
      } else {
        result = {
          isError: true,
          errorCode: 'SEND_FAILED',
          content: makeToolErrorJson('SEND_FAILED', 'Kick failed unexpectedly'),
        };
      }
    }

    await this.pool.query(
      `INSERT INTO agent_tool_executions (run_id, tool_use_id, tool_name, result_content, is_error, error_code, audit_verdict)
       VALUES ($1, $2, 'kick_user', $3, $4, $5, 'pass')
       ON CONFLICT (run_id, tool_use_id) DO NOTHING`,
      [runId, toolUseId, result.content, result.isError, result.errorCode ?? null],
    );

    return { ...result, auditVerdict: 'pass' };
  }
}
