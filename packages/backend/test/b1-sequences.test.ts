import type { AddressInfo } from 'node:net';
import pg from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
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

describe('B1 Scheduled Sequences (S7, S8, Vars, Role Selection, Restart Anti-Avalanche)', () => {
  let pool: pg.Pool;
  let gateway: MockGatewayController;
  let gatewayUrl: string;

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
  });

  afterAll(async () => {
    if (gateway) await gateway.app.close();
    if (pool) await pool.end();
  });

  beforeEach(async () => {
    gateway.reset();
    await pool.query(
      'TRUNCATE TABLE agent_tool_executions, agent_idempotency_keys, agent_pending_messages, agent_run_steps, agent_runs, jobs, gateway_event_dlq, processed_gateway_events, sequence_run_steps, sequence_runs, sequences, messages, group_members, groups, system_events, refresh_tokens, auth_sessions CASCADE',
    );
    await pool.query("UPDATE gateway_sync_state SET last_event_id = 0 WHERE id = 'default'");
    await pool.query(
      "UPDATE accounts SET status = 'idle', platform_user_id = NULL, rate_limited_until = NULL, version = 0",
    );
  });

  async function seedGroupWithRoles(app: Awaited<ReturnType<typeof buildApp>>, adminToken: string) {
    for (const id of ['acc-1', 'acc-2', 'acc-3']) {
      await app.inject({
        method: 'POST',
        url: `/api/accounts/${id}/connect`,
        headers: { authorization: `Bearer ${adminToken}` },
      });
    }
    const gwGroup = await app.gatewayClient.createGroup('acc-1');
    const inv = await app.gatewayClient.createInvite(gwGroup.groupId);
    await app.gatewayClient.joinGroup(gwGroup.groupId, { accountId: 'acc-2', inviteLink: inv.inviteLink });
    await app.gatewayClient.joinGroup(gwGroup.groupId, { accountId: 'acc-3', inviteLink: inv.inviteLink });
    await sleep(120);
    await app.gatewayClient.promoteMember(gwGroup.groupId, { byAccountId: 'acc-1', accountId: 'acc-2' });

    await pool.query(
      `INSERT INTO groups (id, gateway_group_id, status, creator_account_id)
       VALUES ('g-1', $1, 'active', 'acc-1')`,
      [gwGroup.groupId],
    );
    await pool.query(
      `INSERT INTO group_members (group_id, platform_user_id, account_id, role)
       VALUES
         ('g-1', 'plat_acc-1', 'acc-1', 'creator'),
         ('g-1', 'plat_acc-2', 'acc-2', 'admin'),
         ('g-1', 'plat_acc-3', 'acc-3', 'member')
       ON CONFLICT (group_id, platform_user_id) DO UPDATE SET role = EXCLUDED.role`,
    );
    return gwGroup.groupId;
  }

  it('S8 & S7: validates unresolved placeholders with stepIndex/key, enforces concurrent 201/409, and tracks varSources', async () => {
    const config = loadConfig({ DATABASE_URL: testDbUrl, GATEWAY_URL: gatewayUrl });
    const app = await buildApp({ config, pool });

    try {
      const adminToken = (
        await app.inject({
          method: 'POST',
          url: '/api/auth/login',
          payload: { username: 'admin', password: 'admin' },
        })
      ).json().accessToken as string;

      const gwGroupId = await seedGroupWithRoles(app, adminToken);

      const seqRes = await app.inject({
        method: 'POST',
        url: '/api/sequences',
        headers: { authorization: `Bearer ${adminToken}` },
        payload: {
          name: 'S7-S8 序列',
          steps: [
            { index: 1, accountRole: 'admin', text: '活动 {event} 开始于 {time}', delaySeconds: 0 },
            { index: 2, accountRole: 'member', text: '继续 {event}，地点 {room}', delaySeconds: 0 },
            { index: 3, accountRole: 'admin', text: '资料在 {location}，地点仍是 {room}', delaySeconds: 0 },
          ],
          vars: { event: '周会', time: '10:00' },
          stepVars: { '2': { room: '301' }, '3': { location: '共享盘' } },
        },
      });
      expect(seqRes.statusCode).toBe(201);
      const { id: sequenceId } = seqRes.json() as { id: string };

      const listRes = await app.inject({
        method: 'GET',
        url: '/api/sequences',
        headers: { authorization: `Bearer ${adminToken}` },
      });
      expect(listRes.statusCode).toBe(200);
      expect(listRes.json()).toEqual(
        expect.arrayContaining([
          expect.objectContaining({
            id: sequenceId,
            name: 'S7-S8 序列',
            vars: { event: '周会', time: '10:00' },
            stepVars: { '2': { room: '301' }, '3': { location: '共享盘' } },
          }),
        ]),
      );

      // Duplicate sequence name (even with surrounding whitespace) must be rejected with 409
      const dupSeqRes = await app.inject({
        method: 'POST',
        url: '/api/sequences',
        headers: { authorization: `Bearer ${adminToken}` },
        payload: {
          name: '  S7-S8 序列  ',
          steps: [{ index: 1, accountRole: 'admin', text: '重复名称测试', delaySeconds: 0 }],
        },
      });
      expect(dupSeqRes.statusCode).toBe(409);
      expect(dupSeqRes.json().error.code).toBe('SEQUENCE_NAME_EXISTS');

      // S8: step 3 missing {location} (empty string in vars counts as NOT provided!) -> 422, 0 messages, no running record
      const badStart = await app.inject({
        method: 'POST',
        url: '/api/groups/g-1/sequence-runs',
        headers: { authorization: `Bearer ${adminToken}` },
        payload: {
          sequenceId,
          vars: { event: '周会', time: '10:00', location: '' },
          stepVars: { '2': { room: '301' } },
        },
      });
      expect(badStart.statusCode).toBe(422);
      expect(badStart.json().error).toMatchObject({
        code: 'UNRESOLVED_PLACEHOLDER',
        stepIndex: 3,
        key: 'location',
      });
      expect(gateway.getSentMessageCount(gwGroupId)).toBe(0);

      // S7: two concurrent valid starts -> strictly one 201 and one 409 SEQUENCE_ALREADY_RUNNING
      const payload = {
        sequenceId,
        vars: { event: '周会', time: '10:00' },
        stepVars: {
          '2': { room: '301' },
          '3': { room: '', location: '共享盘' }, // empty string in stepVars does NOT change room!
        },
      };
      const [r1, r2] = await Promise.all([
        app.inject({
          method: 'POST',
          url: '/api/groups/g-1/sequence-runs',
          headers: { authorization: `Bearer ${adminToken}` },
          payload,
        }),
        app.inject({
          method: 'POST',
          url: '/api/groups/g-1/sequence-runs',
          headers: { authorization: `Bearer ${adminToken}` },
          payload,
        }),
      ]);
      expect([r1.statusCode, r2.statusCode].sort()).toEqual([201, 409]);
      const okRes = r1.statusCode === 201 ? r1 : r2;
      const conflictRes = r1.statusCode === 409 ? r1 : r2;
      expect(conflictRes.json().error.code).toBe('SEQUENCE_ALREADY_RUNNING');

      const { runId } = okRes.json() as { runId: string };

      const finished = await waitFor(async () => {
        const res = await app.inject({
          method: 'GET',
          url: `/api/sequence-runs/${encodeURIComponent(runId)}`,
          headers: { authorization: `Bearer ${adminToken}` },
        });
        const body = res.json();
        return body.status === 'finished' ? body : false;
      });

      expect(finished.steps).toHaveLength(3);
      expect(finished.steps.every((s: { status: string }) => s.status === 'sent')).toBe(true);
      expect(finished.steps[2].resolvedVars).toEqual({ location: '共享盘', room: '301' });
      expect(finished.steps[2].varSources).toEqual({ location: 'step:3', room: 'step:2' });
      expect(gateway.getSentMessageCount(gwGroupId)).toBe(3);

      // Prototype property names like {toString} must NOT be treated as provided variables
      const protoSeqRes = await app.inject({
        method: 'POST',
        url: '/api/sequences',
        headers: { authorization: `Bearer ${adminToken}` },
        payload: {
          name: 'Prototype Key 校验序列',
          steps: [{ index: 1, accountRole: 'admin', text: '检查 {toString}', delaySeconds: 0 }],
        },
      });
      expect(protoSeqRes.statusCode).toBe(201);
      const protoRunRes = await app.inject({
        method: 'POST',
        url: '/api/groups/g-1/sequence-runs',
        headers: { authorization: `Bearer ${adminToken}` },
        payload: { sequenceId: protoSeqRes.json().id, vars: {}, stepVars: {} },
      });
      expect(protoRunRes.statusCode).toBe(422);
      expect(protoRunRes.json().error).toMatchObject({
        code: 'UNRESOLVED_PLACEHOLDER',
        stepIndex: 1,
        key: 'toString',
      });
    } finally {
      await app.close();
    }
  });

  it('skips missing role step, defers rate_limited step without skipping, and prevents avalanche on restart', async () => {
    const config = loadConfig({ DATABASE_URL: testDbUrl, GATEWAY_URL: gatewayUrl });
    const app = await buildApp({ config, pool });

    try {
      const adminToken = (
        await app.inject({
          method: 'POST',
          url: '/api/auth/login',
          payload: { username: 'admin', password: 'admin' },
        })
      ).json().accessToken as string;

      const gwGroupId = await seedGroupWithRoles(app, adminToken);

      // Disconnect acc-3 (sole member) so member step must be skipped
      await app.inject({
        method: 'POST',
        url: '/api/accounts/acc-3/transition',
        headers: { authorization: `Bearer ${adminToken}` },
        payload: { to: 'disconnected', expectedFrom: 'online' },
      });

      // Disconnect acc-1 and rate-limit acc-2 for 0.6s so admin step defers (not skipped!)
      await app.inject({
        method: 'POST',
        url: '/api/accounts/acc-1/transition',
        headers: { authorization: `Bearer ${adminToken}` },
        payload: { to: 'disconnected', expectedFrom: 'online' },
      });
      await app.accountService.markRateLimited('acc-2', 0.6);

      const { id: sequenceId } = (
        await app.inject({
          method: 'POST',
          url: '/api/sequences',
          headers: { authorization: `Bearer ${adminToken}` },
          payload: {
            name: 'Skip + RateLimit 序列',
            steps: [
              { index: 1, accountRole: 'member', text: 'member step', delaySeconds: 0 },
              { index: 2, accountRole: 'admin', text: 'admin deferred step', delaySeconds: 0 },
            ],
          },
        })
      ).json() as { id: string };

      const { runId } = (
        await app.inject({
          method: 'POST',
          url: '/api/groups/g-1/sequence-runs',
          headers: { authorization: `Bearer ${adminToken}` },
          payload: { sequenceId, vars: {}, stepVars: {} },
        })
      ).json() as { runId: string };

      const done = await waitFor(async () => {
        const run = await app.sequenceService.getSequenceRun(runId);
        return run.status === 'finished' ? run : false;
      });

      expect(done.steps[0].status).toBe('skipped');
      expect(done.steps[0].sentAt).not.toBeNull();
      expect(done.steps[1].status).toBe('sent');
      expect(gateway.getSentMessageCount(gwGroupId)).toBe(1);
    } finally {
      await app.close();
    }

    // Restart anti-avalanche test: seed overdue steps 1 & 2 (delay 1s each) and boot a fresh app
    await pool.query("INSERT INTO sequences (id, name, steps) VALUES ('seq-restart', 'r', '[]'::jsonb)");
    await pool.query(
      "INSERT INTO sequence_runs (id, group_id, sequence_id, status, current_step_index) VALUES ('srun-restart', 'g-1', 'seq-restart', 'running', 1)",
    );
    await pool.query(
      `INSERT INTO sequence_run_steps (run_id, step_index, account_role, text_template, rendered_text, delay_seconds, status, scheduled_at)
       VALUES
         ('srun-restart', 1, 'admin', 'step1', 'step1', 1, 'pending', NOW() - INTERVAL '10 seconds'),
         ('srun-restart', 2, 'admin', 'step2', 'step2', 1, 'pending', NOW() - INTERVAL '5 seconds')`,
    );

    const restarted = await buildApp({ config, pool });
    try {
      // Immediately after boot, step 1 must be rescheduled +1s and step 2 scheduledAt must be NULL
      await sleep(250);
      const mid = await restarted.sequenceService.getSequenceRun('srun-restart');
      expect(mid.steps[0].status).toBe('pending');
      expect(mid.steps[1].scheduledAt).toBeNull();

      // Wait for both steps to finish sequentially
      const after = await waitFor(async () => {
        const run = await restarted.sequenceService.getSequenceRun('srun-restart');
        return run.status === 'finished' ? run : false;
      }, 6000);

      expect(after.steps[0].status).toBe('sent');
      expect(after.steps[1].status).toBe('sent');
      const gapMs =
        new Date(after.steps[1].sentAt!).getTime() - new Date(after.steps[0].sentAt!).getTime();
      expect(gapMs).toBeGreaterThanOrEqual(800);
    } finally {
      await restarted.close();
    }
  });
});
