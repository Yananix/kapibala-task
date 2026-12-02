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

async function pollJob(
  app: Awaited<ReturnType<typeof buildApp>>,
  token: string,
  jobId: string,
  timeoutMs = 5000,
) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const res = await app.inject({
      method: 'GET',
      url: `/api/jobs/${encodeURIComponent(jobId)}`,
      headers: { authorization: `Bearer ${token}` },
    });
    const body = res.json() as { status: string; errors: Array<{ step: string; code: string }>; groupId?: string };
    if (body.status !== 'running') return body;
    await sleep(40);
  }
  throw new Error(`Job ${jobId} did not finish within ${timeoutMs}ms`);
}

describe('A3 Group Creation & B2 Group Lifecycle', () => {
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
    const addr = gateway.app.server.address() as AddressInfo;
    gatewayUrl = `http://127.0.0.1:${addr.port}`;
  });

  afterAll(async () => {
    if (gateway) await gateway.app.close();
    if (pool) await pool.end();
  });

  beforeEach(async () => {
    gateway.reset();
    await pool.query(
      'TRUNCATE TABLE jobs, gateway_event_dlq, processed_gateway_events, sequence_run_steps, sequence_runs, sequences, messages, group_members, groups, system_events, refresh_tokens, auth_sessions CASCADE',
    );
    await pool.query("UPDATE gateway_sync_state SET last_event_id = 0 WHERE id = 'default'");
    await pool.query(
      "UPDATE accounts SET status = 'idle', platform_user_id = NULL, rate_limited_until = NULL, version = 0",
    );
  });

  it('validates create-group inputs, handles INVITE_NOT_READY & INVITE_EXPIRED, promotes member[0], and supports PATCH', async () => {
    gateway.setFaults({
      joinDelayMs: 40,
      inviteReadyAfterMs: 80,
      nextInviteFaults: ['expire_immediately'],
    });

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

      // Validation errors
      const emptyMembers = await app.inject({
        method: 'POST',
        url: '/api/groups',
        headers: { authorization: `Bearer ${adminToken}` },
        payload: { creatorAccountId: 'acc-1', memberAccountIds: [] },
      });
      expect(emptyMembers.statusCode).toBe(400);
      expect(emptyMembers.json().error.code).toBe('VALIDATION_ERROR');

      const creatorInMembers = await app.inject({
        method: 'POST',
        url: '/api/groups',
        headers: { authorization: `Bearer ${adminToken}` },
        payload: { creatorAccountId: 'acc-1', memberAccountIds: ['acc-1'] },
      });
      expect(creatorInMembers.statusCode).toBe(400);

      // Offline account -> 422 ACCOUNT_NOT_ONLINE
      const offlineErr = await app.inject({
        method: 'POST',
        url: '/api/groups',
        headers: { authorization: `Bearer ${adminToken}` },
        payload: { creatorAccountId: 'acc-1', memberAccountIds: ['acc-2'] },
      });
      expect(offlineErr.statusCode).toBe(422);
      expect(offlineErr.json().error.code).toBe('ACCOUNT_NOT_ONLINE');

      // Connect acc-1, acc-2, acc-3
      for (const id of ['acc-1', 'acc-2', 'acc-3']) {
        await app.inject({
          method: 'POST',
          url: `/api/accounts/${id}/connect`,
          headers: { authorization: `Bearer ${adminToken}` },
        });
      }

      // Create group (first invite expires -> retries with new invite; waits readyAfterMs -> joins -> promotes acc-2)
      const createRes = await app.inject({
        method: 'POST',
        url: '/api/groups',
        headers: { authorization: `Bearer ${adminToken}` },
        payload: { creatorAccountId: 'acc-1', memberAccountIds: ['acc-2', 'acc-3'] },
      });
      expect(createRes.statusCode).toBe(202);
      const { jobId } = createRes.json() as { jobId: string };

      const job = await pollJob(app, adminToken, jobId);
      expect(job.status).toBe('finished');
      expect(job.errors).toEqual([]);
      expect(job.groupId).toBeTruthy();

      const groupRes = await app.inject({
        method: 'GET',
        url: `/api/groups/${encodeURIComponent(job.groupId!)}`,
        headers: { authorization: `Bearer ${adminToken}` },
      });
      expect(groupRes.statusCode).toBe(200);
      const group = groupRes.json();
      expect(group.status).toBe('active');
      expect(group.agentEnabled).toBe(false);
      expect(group.autoKickEnabled).toBe(false);
      expect(group.members).toEqual([
        { accountId: 'acc-1', platformUserId: 'plat_acc-1', role: 'creator' },
        { accountId: 'acc-2', platformUserId: 'plat_acc-2', role: 'admin' },
        { accountId: 'acc-3', platformUserId: 'plat_acc-3', role: 'member' },
      ]);

      // PATCH settings
      const patchRes = await app.inject({
        method: 'PATCH',
        url: `/api/groups/${encodeURIComponent(job.groupId!)}`,
        headers: { authorization: `Bearer ${adminToken}` },
        payload: { agentEnabled: true, autoKickEnabled: true },
      });
      expect(patchRes.statusCode).toBe(200);
      expect(patchRes.json().agentEnabled).toBe(true);
      expect(patchRes.json().autoKickEnabled).toBe(true);
    } finally {
      await app.close();
    }
  });

  it('reports JOIN_TIMEOUT when member_joined never arrives, and enforces B2 leave-all ordering and partial-failure semantics', async () => {
    const config = loadConfig({ DATABASE_URL: testDbUrl, GATEWAY_URL: gatewayUrl });
    const app = await buildApp({ config, pool, joinTimeoutMs: 400 });

    try {
      const adminToken = (
        await app.inject({
          method: 'POST',
          url: '/api/auth/login',
          payload: { username: 'admin', password: 'admin' },
        })
      ).json().accessToken as string;

      for (const id of ['acc-1', 'acc-2', 'acc-3']) {
        await app.inject({
          method: 'POST',
          url: `/api/accounts/${id}/connect`,
          headers: { authorization: `Bearer ${adminToken}` },
        });
      }

      // Drop join event for acc-3 -> JOIN_TIMEOUT
      gateway.setFaults({ joinDelayMs: 30, dropJoinForAccounts: ['acc-3'] });
      const createTimeoutRes = await app.inject({
        method: 'POST',
        url: '/api/groups',
        headers: { authorization: `Bearer ${adminToken}` },
        payload: { creatorAccountId: 'acc-1', memberAccountIds: ['acc-2', 'acc-3'] },
      });
      const timeoutJob = await pollJob(app, adminToken, createTimeoutRes.json().jobId);
      expect(timeoutJob.status).toBe('failed');
      expect(timeoutJob.errors).toEqual([{ step: 'join:acc-3', code: 'JOIN_TIMEOUT' }]);

      // Now create a clean 3-member group for leave-all testing
      gateway.setFaults({ joinDelayMs: 30, dropJoinForAccounts: [] });
      const createCleanRes = await app.inject({
        method: 'POST',
        url: '/api/groups',
        headers: { authorization: `Bearer ${adminToken}` },
        payload: { creatorAccountId: 'acc-1', memberAccountIds: ['acc-2', 'acc-3'] },
      });
      const cleanJob = await pollJob(app, adminToken, createCleanRes.json().jobId);
      expect(cleanJob.status).toBe('finished');
      const groupId = cleanJob.groupId!;

      // Inject 500 leave failure for acc-2: acc-3 leaves, acc-2 fails, creator (acc-1) MUST NOT leave!
      gateway.setFaults({ failLeaveForAccounts: ['acc-2'] });
      const partialLeaveRes = await app.inject({
        method: 'POST',
        url: `/api/groups/${encodeURIComponent(groupId)}/leave-all`,
        headers: { authorization: `Bearer ${adminToken}` },
      });
      expect(partialLeaveRes.statusCode).toBe(202);
      const partialJob = await pollJob(app, adminToken, partialLeaveRes.json().jobId);
      expect(partialJob.status).toBe('failed');
      expect(partialJob.errors).toEqual([{ step: 'leave:acc-2', code: 'LEAVE_FAILED' }]);

      const groupAfterPartial = (
        await app.inject({
          method: 'GET',
          url: `/api/groups/${encodeURIComponent(groupId)}`,
          headers: { authorization: `Bearer ${adminToken}` },
        })
      ).json();
      expect(groupAfterPartial.status).toBe('active');
      const dbRemaining = groupAfterPartial.members
        .map((m: { platformUserId: string }) => m.platformUserId)
        .sort();
      const gwRemaining = (await app.gatewayClient.getGroupMembers(groupAfterPartial.gatewayGroupId))
        .map((m) => m.platformUserId)
        .sort();
      expect(dbRemaining).toEqual(['plat_acc-1', 'plat_acc-2']);
      expect(gwRemaining).toEqual(['plat_acc-1', 'plat_acc-2']);

      // Clear leave fault -> leave-all completes cleanly, group becomes 'left' with members = []
      gateway.setFaults({ failLeaveForAccounts: [] });
      const fullLeaveRes = await app.inject({
        method: 'POST',
        url: `/api/groups/${encodeURIComponent(groupId)}/leave-all`,
        headers: { authorization: `Bearer ${adminToken}` },
      });
      const fullJob = await pollJob(app, adminToken, fullLeaveRes.json().jobId);
      expect(fullJob.status).toBe('finished');
      expect(fullJob.errors).toEqual([]);

      const groupAfterFull = (
        await app.inject({
          method: 'GET',
          url: `/api/groups/${encodeURIComponent(groupId)}`,
          headers: { authorization: `Bearer ${adminToken}` },
        })
      ).json();
      expect(groupAfterFull.status).toBe('left');
      expect(groupAfterFull.members).toEqual([]);
      expect(await app.gatewayClient.getGroupMembers(groupAfterFull.gatewayGroupId)).toEqual([]);
    } finally {
      await app.close();
    }
  });

  it('enforces idempotencyKey on POST /api/groups so retries never create duplicate groups', async () => {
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

      for (const id of ['acc-1', 'acc-2', 'acc-3']) {
        await app.inject({
          method: 'POST',
          url: `/api/accounts/${id}/connect`,
          headers: { authorization: `Bearer ${adminToken}` },
        });
      }

      const idempotencyKey = 'idem-create-group-001';
      const [c1, c2] = await Promise.all([
        app.inject({
          method: 'POST',
          url: '/api/groups',
          headers: { authorization: `Bearer ${adminToken}` },
          payload: { creatorAccountId: 'acc-1', memberAccountIds: ['acc-2'], idempotencyKey },
        }),
        app.inject({
          method: 'POST',
          url: '/api/groups',
          headers: { authorization: `Bearer ${adminToken}` },
          payload: { creatorAccountId: 'acc-1', memberAccountIds: ['acc-2'], idempotencyKey },
        }),
      ]);

      expect(c1.statusCode).toBe(202);
      expect(c2.statusCode).toBe(202);
      expect(c1.json().jobId).toBe(c2.json().jobId);

      // Mismatched payload with same idempotencyKey -> 409 IDEMPOTENCY_CONFLICT
      const conflictRes = await app.inject({
        method: 'POST',
        url: '/api/groups',
        headers: { authorization: `Bearer ${adminToken}` },
        payload: { creatorAccountId: 'acc-1', memberAccountIds: ['acc-3'], idempotencyKey },
      });
      expect(conflictRes.statusCode).toBe(409);
      expect(conflictRes.json().error.code).toBe('IDEMPOTENCY_CONFLICT');

      const job = await pollJob(app, adminToken, c1.json().jobId);
      expect(job.status).toBe('finished');

      const listRes = await app.inject({
        method: 'GET',
        url: '/api/groups',
        headers: { authorization: `Bearer ${adminToken}` },
      });
      expect(listRes.json()).toHaveLength(1);
      expect(gateway.getGroupCount()).toBe(1);

      // Simulate crash AFTER gateway created the group but BEFORE local DB persisted groupId/state:
      const crashJobId = 'job_crash_before_local_commit';
      const gwCreated = await app.gatewayClient.createGroup('acc-1', crashJobId);
      expect(gateway.getGroupCount()).toBe(2);

      await pool.query(
        `INSERT INTO jobs (id, type, status, payload, state, errors, lease_owner, lease_until)
         VALUES ($1, 'create_group', 'running', $2::jsonb, '{}'::jsonb, '[]'::jsonb, NULL, NULL)`,
        [crashJobId, JSON.stringify({ creatorAccountId: 'acc-1', memberAccountIds: ['acc-3'] })],
      );

      await app.groupService.resumeRunningJobs();
      const recoveredJob = await pollJob(app, adminToken, crashJobId);
      expect(recoveredJob.status).toBe('finished');
      expect(recoveredJob.errors).toEqual([]);
      // Must reuse the existing gateway group instead of creating a 3rd group on gateway!
      expect(gateway.getGroupCount()).toBe(2);

      const groupsAfterRecovery = (
        await app.inject({
          method: 'GET',
          url: '/api/groups',
          headers: { authorization: `Bearer ${adminToken}` },
        })
      ).json() as Array<{ gatewayGroupId: string }>;
      expect(groupsAfterRecovery.some((g) => g.gatewayGroupId === gwCreated.groupId)).toBe(true);
    } finally {
      await app.close();
    }
  });
});
