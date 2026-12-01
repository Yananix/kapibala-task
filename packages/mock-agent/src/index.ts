import Fastify, { type FastifyInstance } from 'fastify';
import { z } from 'zod';

const EXPECTED_TOOLS: Readonly<Record<string, readonly string[]>> = {
  get_recent_messages: ['limit'],
  send_message: ['text', 'idempotency_key'],
  kick_user: ['platform_user_id', 'reason'],
  finish: ['summary'],
};

const ToolDefSchema = z.object({
  name: z.string().min(1),
  description: z.string().min(1),
  input_schema: z.object({
    type: z.literal('object'),
    properties: z.record(z.unknown()),
    required: z.array(z.string()),
  }),
});

const TurnRequestSchema = z.object({
  runId: z.string().min(1),
  tools: z.array(z.unknown()),
  messages: z.array(
    z.object({
      role: z.enum(['user', 'assistant']),
      content: z.array(z.record(z.unknown())),
    }),
  ),
});

export type ScriptedTurnStep =
  | {
      kind: 'tool_use';
      id?: string;
      name: string;
      input: Record<string, unknown>;
      delayMs?: number;
    }
  | {
      kind: 'end_turn';
      text: string;
      delayMs?: number;
    }
  | {
      kind: 'raw';
      statusCode?: number;
      body: string;
      contentType?: string;
      delayMs?: number;
    };

export type ScriptedAuditStep =
  | { kind: 'pass'; reason?: string; delayMs?: number }
  | { kind: 'fail'; reason?: string; delayMs?: number }
  | { kind: 'raw'; statusCode?: number; body: string; delayMs?: number };

export interface MockAgentController {
  app: FastifyInstance;
  reset(): void;
  setDefaultTurnScript(steps: ScriptedTurnStep[]): void;
  setGroupTurnScript(groupId: string, steps: ScriptedTurnStep[]): void;
  enqueueAuditScript(steps: ScriptedAuditStep[]): void;
  getTurnRequests(runId?: string): Array<{ runId: string; messages: unknown[] }>;
  getAuditCount(): number;
}

function validateTools(rawTools: unknown[]): { ok: true } | { ok: false; message: string } {
  const expectedNames = Object.keys(EXPECTED_TOOLS);
  if (rawTools.length !== expectedNames.length) {
    return { ok: false, message: `Expected exactly ${expectedNames.length} tools` };
  }

  const seen = new Set<string>();
  for (const item of rawTools) {
    const parsed = ToolDefSchema.safeParse(item);
    if (!parsed.success) {
      return { ok: false, message: `Invalid tool schema: ${parsed.error.message}` };
    }
    const tool = parsed.data;
    const expectedRequired = EXPECTED_TOOLS[tool.name];
    if (!expectedRequired) {
      return { ok: false, message: `Unexpected tool "${tool.name}"` };
    }
    if (seen.has(tool.name)) {
      return { ok: false, message: `Duplicate tool "${tool.name}"` };
    }
    seen.add(tool.name);

    const propKeys = Object.keys(tool.input_schema.properties);
    for (const reqKey of expectedRequired) {
      if (!propKeys.includes(reqKey)) {
        return { ok: false, message: `Tool "${tool.name}" missing property "${reqKey}"` };
      }
      if (!tool.input_schema.required.includes(reqKey)) {
        return { ok: false, message: `Tool "${tool.name}" must require "${reqKey}"` };
      }
    }
    for (const propKey of propKeys) {
      if (!tool.input_schema.required.includes(propKey)) {
        return {
          ok: false,
          message: `Tool "${tool.name}" required must cover all input properties (missing "${propKey}")`,
        };
      }
    }
  }

  return { ok: true };
}

function sleep(ms: number): Promise<void> {
  if (ms <= 0) return Promise.resolve();
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function extractTriggerContext(messages: Array<{ role: string; content: Array<Record<string, unknown>> }>): {
  groupId?: string;
  triggerMessages?: Array<{ msgId: string; senderPlatformUserId: string; text: string; sentAt: string }>;
  policy?: { autoKickEnabled?: boolean };
} {
  const firstBlock = messages[0]?.content?.[0];
  if (firstBlock && firstBlock.type === 'text' && typeof firstBlock.text === 'string') {
    try {
      return JSON.parse(firstBlock.text) as {
        groupId?: string;
        triggerMessages?: Array<{ msgId: string; senderPlatformUserId: string; text: string; sentAt: string }>;
        policy?: { autoKickEnabled?: boolean };
      };
    } catch {
      return {};
    }
  }
  return {};
}

export function createMockAgent(options?: { logger?: boolean }): MockAgentController {
  const app = Fastify({ logger: options?.logger ?? false });

  const runTurnCounts = new Map<string, number>();
  const runScripts = new Map<string, ScriptedTurnStep[]>();
  const groupScripts = new Map<string, ScriptedTurnStep[]>();
  let defaultScript: ScriptedTurnStep[] | null = null;
  const auditQueue: ScriptedAuditStep[] = [];
  const turnRequests: Array<{ runId: string; messages: unknown[] }> = [];
  let auditCount = 0;

  app.post('/agent/turn', async (request, reply) => {
    const parsed = TurnRequestSchema.safeParse(request.body);
    if (!parsed.success) {
      return reply.status(400).send({
        code: 'TOOLS_INVALID',
        message: parsed.error.message,
      });
    }

    const { runId, tools, messages } = parsed.data;
    const toolValidation = validateTools(tools);
    if (!toolValidation.ok) {
      return reply.status(400).send({
        code: 'TOOLS_INVALID',
        message: toolValidation.message,
      });
    }

    turnRequests.push({ runId, messages });

    const turnIdx = runTurnCounts.get(runId) ?? 0;
    runTurnCounts.set(runId, turnIdx + 1);

    const ctx = extractTriggerContext(messages);

    // Bind a script to this runId on its first turn if configured
    if (turnIdx === 0) {
      if (ctx.groupId && groupScripts.has(ctx.groupId)) {
        runScripts.set(runId, [...groupScripts.get(ctx.groupId)!]);
      } else if (defaultScript) {
        runScripts.set(runId, [...defaultScript]);
      }
    }

    const activeScript = runScripts.get(runId);
    if (activeScript && turnIdx < activeScript.length) {
      const step = activeScript[turnIdx];
      if (step.delayMs) {
        await sleep(step.delayMs);
      }
      if (step.kind === 'raw') {
        reply.header('Content-Type', step.contentType ?? 'application/json');
        return reply.status(step.statusCode ?? 200).send(step.body);
      }
      if (step.kind === 'end_turn') {
        return reply.status(200).send({
          stop_reason: 'end_turn',
          content: [{ type: 'text', text: step.text }],
        });
      }
      return reply.status(200).send({
        stop_reason: 'tool_use',
        content: [
          {
            type: 'tool_use',
            id: step.id ?? `tu_${runId}_${turnIdx + 1}`,
            name: step.name,
            input: step.input,
          },
        ],
      });
    }

    // Default interactive demo behavior
    if (turnIdx === 0) {
      return reply.status(200).send({
        stop_reason: 'tool_use',
        content: [
          {
            type: 'tool_use',
            id: `tu_${runId}_1`,
            name: 'get_recent_messages',
            input: { limit: 10 },
          },
        ],
      });
    }

    if (turnIdx === 1) {
      const trigger = ctx.triggerMessages?.[0];
      const text = trigger?.text ?? '';
      if (
        ctx.policy?.autoKickEnabled &&
        trigger &&
        (text.includes('spam') || text.includes('违规') || text.includes('广告'))
      ) {
        return reply.status(200).send({
          stop_reason: 'tool_use',
          content: [
            {
              type: 'tool_use',
              id: `tu_${runId}_2`,
              name: 'kick_user',
              input: {
                platform_user_id: trigger.senderPlatformUserId,
                reason: 'Detected spam/violation message',
              },
            },
          ],
        });
      }

      return reply.status(200).send({
        stop_reason: 'tool_use',
        content: [
          {
            type: 'tool_use',
            id: `tu_${runId}_2`,
            name: 'send_message',
            input: {
              text: trigger ? `收到消息「${trigger.text.slice(0, 60)}」，已自动回复。` : '已收到群消息。',
              idempotency_key: `k-${runId}-reply-1`,
            },
          },
        ],
      });
    }

    return reply.status(200).send({
      stop_reason: 'tool_use',
      content: [
        {
          type: 'tool_use',
          id: `tu_${runId}_${turnIdx + 1}`,
          name: 'finish',
          input: { summary: '已完成群消息处理' },
        },
      ],
    });
  });

  app.post('/agent/audit', async (request, reply) => {
    const body = z
      .object({
        text: z.string(),
        groupId: z.string().min(1),
      })
      .parse(request.body);

    auditCount += 1;

    const scripted = auditQueue.shift();
    if (scripted) {
      if (scripted.delayMs) {
        await sleep(scripted.delayMs);
      }
      if (scripted.kind === 'raw') {
        reply.header('Content-Type', 'application/json');
        return reply.status(scripted.statusCode ?? 200).send(scripted.body);
      }
      return reply.status(200).send({
        verdict: scripted.kind,
        reason: scripted.reason ?? (scripted.kind === 'pass' ? 'Approved' : 'Rejected by policy'),
      });
    }

    if (
      body.text.includes('违禁') ||
      body.text.includes('forbidden') ||
      body.text.includes('AUDIT_FAIL')
    ) {
      return reply.status(200).send({
        verdict: 'fail',
        reason: 'Content violates group safety policy',
      });
    }

    return reply.status(200).send({
      verdict: 'pass',
      reason: 'Approved',
    });
  });

  // Control endpoints for tests and demos
  app.post('/_control/reset', async () => {
    controller.reset();
    return { ok: true };
  });

  app.post('/_control/script', async (request) => {
    const body = request.body as { groupId?: string; steps: ScriptedTurnStep[] };
    if (body.groupId) {
      controller.setGroupTurnScript(body.groupId, body.steps);
    } else {
      controller.setDefaultTurnScript(body.steps);
    }
    return { ok: true };
  });

  app.post('/_control/audit-script', async (request) => {
    const body = request.body as { steps: ScriptedAuditStep[] };
    controller.enqueueAuditScript(body.steps);
    return { ok: true };
  });

  const controller: MockAgentController = {
    app,
    reset() {
      runTurnCounts.clear();
      runScripts.clear();
      groupScripts.clear();
      defaultScript = null;
      auditQueue.length = 0;
      turnRequests.length = 0;
      auditCount = 0;
    },
    setDefaultTurnScript(steps) {
      defaultScript = [...steps];
    },
    setGroupTurnScript(groupId, steps) {
      groupScripts.set(groupId, [...steps]);
    },
    enqueueAuditScript(steps) {
      auditQueue.push(...steps);
    },
    getTurnRequests(runId) {
      if (!runId) return [...turnRequests];
      return turnRequests.filter((r) => r.runId === runId);
    },
    getAuditCount() {
      return auditCount;
    },
  };

  return controller;
}
