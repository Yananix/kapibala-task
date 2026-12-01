import type { AddressInfo } from 'node:net';
import pg from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createMockAgent, type MockAgentController } from '../../mock-agent/src/index.js';
import { createMockGateway, type MockGatewayController } from '../../mock-gateway/src/index.js';
import { buildApp } from '../src/app.js';
import { loadConfig } from '../src/config.js';
import { runMigrations } from '../src/db/migrator.js';
import { createPool } from '../src/db/pool.js';

const baseUrl =
  process.env.TEST_DATABASE_URL ??
  process.env.DATABASE_URL ??
  'postgres://postgres:postgres@localhost:5432/kapibala';

function deriveDbUrl(urlStr: string, dbName: string): string {
  const url = new URL(urlStr);
  url.pathname = `/${dbName}`;
  return url.toString();
}

const maintenanceUrl = deriveDbUrl(baseUrl, 'postgres');
const testDbUrl = deriveDbUrl(baseUrl, 'kapibala_test');

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function waitFor<T>(fn: () => Promise<T | false>, timeoutMs = 6000): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const val = await fn();
    if (val) return val;
    await sleep(40);
  }
  throw new Error(`waitFor timed out after ${timeoutMs}ms`);
}

describe('A5 Agent Integration (S5, S6, Audit, Batching, Crash Recovery)', () => {
  let pool: pg.Pool;
  let gateway: MockGatewayController;
  let agent: MockAgentController;
  let gatewayUrl: string;
  let agentUrl: string;

  beforeAll(async () => {
    const adminPool = new pg.Pool({ connectionString: maintenanceUrl });
    try {
      const existing = await adminPool.query<{ exists: boolean }>(
        'SELECT EXISTS(SELECT 1 FROM pg_database WHERE datname = $1) AS exists',
        ['kapibala_test'],
      );
      if (!existing.rows[0]?.exists) {
        await adminPool.query('CREATE DATABASE kapibala_test');
      }
    } finally {
      await adminPool.end();
    }

    pool = createPool(testDbUrl);
    await runMigrations(pool);

    gateway = createMockGateway();
    await gateway.app.listen({ port: 0, host: '127.0.0.1' });
    gatewayUrl = `http://127.0.0.1:${(gateway.app.server.address() as AddressInfo).port}`;

    agent = createMockAgent();
    await agent.app.listen({ port: 0, host: '127.0.0.1' });
    agentUrl = `http://127.0.0.1:${(agent.app.server.address() as AddressInfo).port}`;
  });

  afterAll(async () => {
    if (agent) await agent.app.close();
    if (gateway) await gateway.app.close();
    if (pool) await pool.end();
  });

  beforeEach(async () => {
    gateway.reset();
    agent.reset();
    await pool.query(
      'TRUNCATE TABLE agent_tool_executions, agent_idempotency_keys, agent_pending_messages, agent_run_steps, agent_runs, jobs, gateway_event_dlq, processed_gateway_events, sequence_run_steps, sequence_runs, sequences, messages, group_members, groups, system_events, refresh_tokens, auth_sessions CASCADE',
    );
    await pool.query("UPDATE gateway_sync_state SET last_event_id = 0 WHERE id = 'default'");
    await pool.query(
      "UPDATE accounts SET status = 'idle', platform_user_id = NULL, rate_limited_until = NULL, version = 0",
    );
  });

  async function seedAgentGroup(
    app: Awaited<ReturnType<typeof buildApp>>,
    adminToken: string,
    autoKickEnabled = false,
  ) {
    await app.inject({
      method: 'POST',
      url: '/api/accounts/acc-1/connect',
      headers: { authorization: `Bearer ${adminToken}` },
    });
    const gwGroup = await app.gatewayClient.createGroup('acc-1');
    await pool.query(
      `INSERT INTO groups (id, gateway_group_id, status, creator_account_id, agent_enabled, auto_kick_enabled)
       VALUES ('g-1', $1, 'active', 'acc-1', TRUE, $2)`,
      [gwGroup.groupId, autoKickEnabled],
    );
    await pool.query(
      `INSERT INTO group_members (group_id, platform_user_id, account_id, role)
       VALUES ('g-1', 'plat_acc-1', 'acc-1', 'creator')`,
    );
    return gwGroup.groupId;
  }

  it('runs default tool_use flow on external message and batches pending messages into next run', async () => {
    const config = loadConfig({
      DATABASE_URL: testDbUrl,
      GATEWAY_URL: gatewayUrl,
      AGENT_URL: agentUrl,
    });
    const app = await buildApp({ config, pool });

    try {
      const adminToken = (
        await app.inject({
          method: 'POST',
          url: '/api/auth/login',
          payload: { username: 'admin', password: 'admin' },
        })
      ).json().accessToken as string;

      const gwGroupId = await seedAgentGroup(app, adminToken);

      // Add a small delay on turn 1 so we can inject 2 pending messages while run 1 is running
      agent.setGroupTurnScript('g-1', [
        { kind: 'tool_use', id: 'tu_1', name: 'get_recent_messages', input: { limit: 10 }, delayMs: 250 },
        {
          kind: 'tool_use',
          id: 'tu_2',
          name: 'send_message',
          input: { text: '你好，这是自动回复', idempotency_key: 'k-1' },
        },
        { kind: 'tool_use', id: 'tu_3', name: 'finish', input: { summary: '已回复用户' } },
      ]);

      gateway.emitExternalMessage({
        groupId: gwGroupId,
        senderPlatformUserId: 'ext_1',
        text: '有人在吗？',
      });

      // Wait for run 1 to start, then send 2 more external messages during run 1
      await waitFor(async () => (await app.agentService.getActiveRunIdForGroup('g-1')) !== null);

      gateway.emitExternalMessage({
        groupId: gwGroupId,
        senderPlatformUserId: 'ext_2',
        text: '追问1',
      });
      gateway.emitExternalMessage({
        groupId: gwGroupId,
        senderPlatformUserId: 'ext_3',
        text: '追问2',
      });

      // Wait until 2 finished runs exist
      const runs = await waitFor(async () => {
        const res = await app.inject({
          method: 'GET',
          url: '/api/groups/g-1/agent-runs',
          headers: { authorization: `Bearer ${adminToken}` },
        });
        const list = res.json() as Array<{ id: string; status: string; endReason: string | null }>;
        return list.length === 2 && list.every((r) => r.status === 'finished') ? list : false;
      }, 6000);

      expect(runs).toHaveLength(2);
      expect(runs.every((r) => r.endReason === 'final')).toBe(true);

      // Verify run 2 batched BOTH pending messages in triggerMessages
      const run2HistoryRes = await pool.query<{ messages_history: Array<{ content: Array<{ text: string }> }> }>(
        'SELECT messages_history FROM agent_runs WHERE id = $1',
        [runs[0].id],
      );
      const triggerCtx = JSON.parse(run2HistoryRes.rows[0].messages_history[0].content[0].text);
      expect(triggerCtx.triggerMessages.map((m: { text: string }) => m.text)).toEqual(['追问1', '追问2']);

      // Check run 1 details via GET /api/agent-runs/:id
      const detail = (
        await app.inject({
          method: 'GET',
          url: `/api/agent-runs/${encodeURIComponent(runs[1].id)}`,
          headers: { authorization: `Bearer ${adminToken}` },
        })
      ).json();
      expect(detail.steps).toHaveLength(3);
      expect(detail.steps[1].auditVerdict).toBe('pass');
      expect(detail.summary).toBe('已回复用户');
    } finally {
      await app.close();
    }
  });

  it('S5: deduplicates send_message retry with same idempotency_key after 504 without re-auditing or double-sending', async () => {
    const config = loadConfig({
      DATABASE_URL: testDbUrl,
      GATEWAY_URL: gatewayUrl,
      AGENT_URL: agentUrl,
    });
    const app = await buildApp({ config, pool, agentSendWaitMs: 250 });

    try {
      const adminToken = (
        await app.inject({
          method: 'POST',
          url: '/api/auth/login',
          payload: { username: 'admin', password: 'admin' },
        })
      ).json().accessToken as string;

      const gwGroupId = await seedAgentGroup(app, adminToken);

      // Gateway returns 504 on first send, then lands the message 400ms later
      gateway.setFaults({
        nextSendFaults: [{ accountId: 'acc-1', mode: 'timeout_land', landAfterMs: 400 }],
      });

      // Agent tries send_message, gets SEND_TIMEOUT, waits 350ms, retries with SAME idempotency_key
      agent.setGroupTurnScript('g-1', [
        {
          kind: 'tool_use',
          id: 'tu_send_1',
          name: 'send_message',
          input: { text: '幂等测试消息', idempotency_key: 'idem-s5' },
        },
        {
          kind: 'tool_use',
          id: 'tu_send_2',
          name: 'send_message',
          input: { text: '幂等测试消息', idempotency_key: 'idem-s5' },
          delayMs: 350,
        },
        { kind: 'tool_use', id: 'tu_done', name: 'finish', input: { summary: 'S5 done' } },
      ]);

      gateway.emitExternalMessage({
        groupId: gwGroupId,
        senderPlatformUserId: 'ext_s5',
        text: 'trigger S5',
      });

      const finishedRun = await waitFor(async () => {
        const list = await app.agentService.listGroupRuns('g-1');
        return list[0] && list[0].status !== 'running' ? list[0] : false;
      }, 6000);

      expect(finishedRun.status).toBe('finished');
      expect(finishedRun.endReason).toBe('final');

      // Strictly 1 message in gateway and strictly 1 audit call!
      expect(gateway.getSentMessageCount(gwGroupId)).toBe(1);
      expect(agent.getAuditCount()).toBe(1);

      const detail = await app.agentService.getRun(finishedRun.id);
      expect(detail.steps![0].isError).toBe(true);
      expect(detail.steps![0].errorCode).toBe('SEND_TIMEOUT');
      expect(detail.steps![1].isError).toBe(false);
      expect(detail.steps![1].resultSummary).toContain('"deliveryStatus":"sent"');
    } finally {
      await app.close();
    }
  });

  it('S6 & Audit: handles malformed JSON, unknown tool, POLICY_DENIED, and 3x audit failure -> blocked', async () => {
    const config = loadConfig({
      DATABASE_URL: testDbUrl,
      GATEWAY_URL: gatewayUrl,
      AGENT_URL: agentUrl,
    });
    const app = await buildApp({ config, pool });

    try {
      const adminToken = (
        await app.inject({
          method: 'POST',
          url: '/api/auth/login',
          payload: { username: 'admin', password: 'admin' },
        })
      ).json().accessToken as string;

      const gwGroupId = await seedAgentGroup(app, adminToken, false);

      // S6: fenced bad JSON -> unknown tool -> kick_user POLICY_DENIED -> end_turn
      agent.setGroupTurnScript('g-1', [
        { kind: 'raw', body: '```json\n{"stop_reason":"end_turn"}\n```' },
        { kind: 'tool_use', id: 'tu_unk', name: 'mystery_tool', input: {} },
        {
          kind: 'tool_use',
          id: 'tu_kick',
          name: 'kick_user',
          input: { platform_user_id: 'ext_bad', reason: 'spam' },
        },
        { kind: 'end_turn', text: 'ended gracefully after errors' },
      ]);

      gateway.emitExternalMessage({
        groupId: gwGroupId,
        senderPlatformUserId: 'ext_s6',
        text: 'trigger S6',
      });

      const s6Run = await waitFor(async () => {
        const list = await app.agentService.listGroupRuns('g-1');
        return list[0] && list[0].status !== 'running' ? list[0] : false;
      });
      expect(s6Run.status).toBe('finished');
      expect(s6Run.endReason).toBe('final');
      expect(s6Run.summary).toBe('ended gracefully after errors');

      const s6Detail = await app.agentService.getRun(s6Run.id);
      expect(s6Detail.steps![0].kind).toBe('protocol_error');
      expect(s6Detail.steps![0].errorCode).toBe('BAD_JSON');
      expect(s6Detail.steps![0].rawResponse).toContain('```json');
      expect(s6Detail.steps![1].errorCode).toBe('UNKNOWN_TOOL');
      expect(s6Detail.steps![2].errorCode).toBe('POLICY_DENIED');
      expect(s6Detail.steps![3].kind).toBe('final');

      // Audit fails 3 times -> blocked / audit_blocked, message NOT sent
      agent.enqueueAuditScript([
        { kind: 'raw', statusCode: 500, body: 'err1' },
        { kind: 'raw', statusCode: 200, body: '{"verdict":"invalid"}' },
        { kind: 'raw', statusCode: 500, body: 'err3' },
      ]);
      agent.setGroupTurnScript('g-1', [
        {
          kind: 'tool_use',
          id: 'tu_blocked_send',
          name: 'send_message',
          input: { text: 'should not send', idempotency_key: 'k-blk' },
        },
      ]);

      gateway.emitExternalMessage({
        groupId: gwGroupId,
        senderPlatformUserId: 'ext_audit',
        text: 'trigger audit block',
      });

      const blockedRun = await waitFor(async () => {
        const list = await app.agentService.listGroupRuns('g-1');
        return list.length === 2 && list[0].status !== 'running' ? list[0] : false;
      });
      expect(blockedRun.status).toBe('blocked');
      expect(blockedRun.endReason).toBe('audit_blocked');
      expect(gateway.getSentMessageCount(gwGroupId)).toBe(0);
    } finally {
      await app.close();
    }
  });

  it('resumes an interrupted running run across restart with the same runId', async () => {
    const config = loadConfig({
      DATABASE_URL: testDbUrl,
      GATEWAY_URL: gatewayUrl,
      AGENT_URL: agentUrl,
    });

    // Seed group + an in-progress run left over from a simulated crash
    const setupApp = await buildApp({ config, pool, startBackgroundWorkers: false });
    try {
      const adminToken = (
        await setupApp.inject({
          method: 'POST',
          url: '/api/auth/login',
          payload: { username: 'admin', password: 'admin' },
        })
      ).json().accessToken as string;
      await seedAgentGroup(setupApp, adminToken);

      const history = [
        {
          role: 'user',
          content: [{ type: 'text', text: JSON.stringify({ groupId: 'g-1', triggerMessages: [] }) }],
        },
      ];
      await pool.query(
        `INSERT INTO agent_runs (id, group_id, status, messages_history, step_count)
         VALUES ('arun-resume-1', 'g-1', 'running', $1::jsonb, 1)`,
        [JSON.stringify(history)],
      );
    } finally {
      await setupApp.close();
    }

    agent.setGroupTurnScript('g-1', [
      { kind: 'tool_use', id: 'tu_resumed', name: 'finish', input: { summary: 'resumed ok' } },
    ]);

    const restartedApp = await buildApp({ config, pool });
    try {
      const resumed = await waitFor(async () => {
        const r = await restartedApp.agentService.getRun('arun-resume-1');
        return r.status !== 'running' ? r : false;
      });
      expect(resumed.id).toBe('arun-resume-1');
      expect(resumed.status).toBe('finished');
      expect(resumed.summary).toBe('resumed ok');

      const reqs = agent.getTurnRequests('arun-resume-1');
      expect(reqs.length).toBeGreaterThanOrEqual(1);
    } finally {
      await restartedApp.close();
    }
  });
});
