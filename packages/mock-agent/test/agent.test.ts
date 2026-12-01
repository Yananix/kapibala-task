import { afterEach, describe, expect, it } from 'vitest';
import { createMockAgent, type MockAgentController } from '../src/index.js';

const VALID_TOOLS = [
  {
    name: 'get_recent_messages',
    description: 'Fetch recent group messages',
    input_schema: {
      type: 'object',
      properties: { limit: { type: 'number' } },
      required: ['limit'],
    },
  },
  {
    name: 'send_message',
    description: 'Send a message to the group',
    input_schema: {
      type: 'object',
      properties: {
        text: { type: 'string' },
        idempotency_key: { type: 'string' },
      },
      required: ['text', 'idempotency_key'],
    },
  },
  {
    name: 'kick_user',
    description: 'Remove a user from the group',
    input_schema: {
      type: 'object',
      properties: {
        platform_user_id: { type: 'string' },
        reason: { type: 'string' },
      },
      required: ['platform_user_id', 'reason'],
    },
  },
  {
    name: 'finish',
    description: 'Finish the agent run',
    input_schema: {
      type: 'object',
      properties: { summary: { type: 'string' } },
      required: ['summary'],
    },
  },
];

describe('Mock Agent (Spec 2.2)', () => {
  let agent: MockAgentController | null = null;

  afterEach(async () => {
    if (agent) {
      await agent.app.close();
      agent = null;
    }
  });

  it('rejects invalid tool schemas with 400 TOOLS_INVALID', async () => {
    agent = createMockAgent();

    const missingTool = await agent.app.inject({
      method: 'POST',
      url: '/agent/turn',
      payload: {
        runId: 'run-1',
        tools: VALID_TOOLS.slice(0, 3),
        messages: [{ role: 'user', content: [{ type: 'text', text: '{}' }] }],
      },
    });
    expect(missingTool.statusCode).toBe(400);
    expect(missingTool.json().code).toBe('TOOLS_INVALID');

    const badRequired = VALID_TOOLS.map((t) =>
      t.name === 'send_message'
        ? { ...t, input_schema: { ...t.input_schema, required: ['text'] } }
        : t,
    );
    const res = await agent.app.inject({
      method: 'POST',
      url: '/agent/turn',
      payload: {
        runId: 'run-2',
        tools: badRequired,
        messages: [{ role: 'user', content: [{ type: 'text', text: '{}' }] }],
      },
    });
    expect(res.statusCode).toBe(400);
    expect(res.json().code).toBe('TOOLS_INVALID');
  });

  it('runs default 3-turn tool_use flow per runId and supports scripted bad responses', async () => {
    agent = createMockAgent();
    const trigger = JSON.stringify({
      groupId: 'g-1',
      triggerMessages: [
        { msgId: 'm1', senderPlatformUserId: 'ext_1', text: 'hello', sentAt: '2026-12-01T00:00:00.000Z' },
      ],
      policy: { autoKickEnabled: false },
      ownPlatformUserIds: ['plat_acc-1'],
    });

    const t1 = await agent.app.inject({
      method: 'POST',
      url: '/agent/turn',
      payload: {
        runId: 'run-default',
        tools: VALID_TOOLS,
        messages: [{ role: 'user', content: [{ type: 'text', text: trigger }] }],
      },
    });
    expect(t1.statusCode).toBe(200);
    expect(t1.json().content[0].name).toBe('get_recent_messages');

    const t2 = await agent.app.inject({
      method: 'POST',
      url: '/agent/turn',
      payload: {
        runId: 'run-default',
        tools: VALID_TOOLS,
        messages: [{ role: 'user', content: [{ type: 'text', text: trigger }] }],
      },
    });
    expect(t2.statusCode).toBe(200);
    expect(t2.json().content[0].name).toBe('send_message');

    const t3 = await agent.app.inject({
      method: 'POST',
      url: '/agent/turn',
      payload: {
        runId: 'run-default',
        tools: VALID_TOOLS,
        messages: [{ role: 'user', content: [{ type: 'text', text: trigger }] }],
      },
    });
    expect(t3.statusCode).toBe(200);
    expect(t3.json().content[0].name).toBe('finish');

    // Scripted raw markdown-fenced JSON + unknown tool + end_turn
    agent.setGroupTurnScript('g-script', [
      { kind: 'raw', body: '```json\n{"stop_reason":"end_turn"}\n```' },
      { kind: 'tool_use', id: 'tu_bad', name: 'nonexistent_tool', input: {} },
      { kind: 'end_turn', text: 'all done' },
    ]);
    const triggerScript = JSON.stringify({ groupId: 'g-script', triggerMessages: [] });
    const s1 = await agent.app.inject({
      method: 'POST',
      url: '/agent/turn',
      payload: {
        runId: 'run-script',
        tools: VALID_TOOLS,
        messages: [{ role: 'user', content: [{ type: 'text', text: triggerScript }] }],
      },
    });
    expect(s1.body).toContain('```json');

    const s2 = await agent.app.inject({
      method: 'POST',
      url: '/agent/turn',
      payload: {
        runId: 'run-script',
        tools: VALID_TOOLS,
        messages: [{ role: 'user', content: [{ type: 'text', text: triggerScript }] }],
      },
    });
    expect(s2.json().content[0].name).toBe('nonexistent_tool');

    const s3 = await agent.app.inject({
      method: 'POST',
      url: '/agent/turn',
      payload: {
        runId: 'run-script',
        tools: VALID_TOOLS,
        messages: [{ role: 'user', content: [{ type: 'text', text: triggerScript }] }],
      },
    });
    expect(s3.json()).toEqual({
      stop_reason: 'end_turn',
      content: [{ type: 'text', text: 'all done' }],
    });
  });

  it('supports default and scripted /agent/audit responses', async () => {
    agent = createMockAgent();

    const pass = await agent.app.inject({
      method: 'POST',
      url: '/agent/audit',
      payload: { text: 'hello everyone', groupId: 'g-1' },
    });
    expect(pass.statusCode).toBe(200);
    expect(pass.json().verdict).toBe('pass');

    const fail = await agent.app.inject({
      method: 'POST',
      url: '/agent/audit',
      payload: { text: '包含违禁内容', groupId: 'g-1' },
    });
    expect(fail.statusCode).toBe(200);
    expect(fail.json().verdict).toBe('fail');

    agent.enqueueAuditScript([
      { kind: 'raw', statusCode: 500, body: 'server error' },
      { kind: 'raw', statusCode: 200, body: '{"verdict":"maybe"}' },
    ]);

    const a1 = await agent.app.inject({
      method: 'POST',
      url: '/agent/audit',
      payload: { text: 'test', groupId: 'g-1' },
    });
    expect(a1.statusCode).toBe(500);

    const a2 = await agent.app.inject({
      method: 'POST',
      url: '/agent/audit',
      payload: { text: 'test', groupId: 'g-1' },
    });
    expect(a2.json().verdict).toBe('maybe');
  });
});
