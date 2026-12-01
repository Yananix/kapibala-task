import type { AddressInfo } from 'node:net';
import type { WsEventFrame } from '@kapibala/shared';
import pg from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import WebSocket from 'ws';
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

async function connectWsClient(
  wsUrl: string,
  authPayload: { type: 'auth'; accessToken: string; sinceSeq?: number },
): Promise<{
  ws: WebSocket;
  authReply: Record<string, unknown>;
  frames: WsEventFrame[];
  waitForFrames: (count: number, timeoutMs?: number) => Promise<WsEventFrame[]>;
}> {
  const ws = new WebSocket(wsUrl);
  const frames: WsEventFrame[] = [];
  let resolveAuth!: (msg: Record<string, unknown>) => void;
  const authPromise = new Promise<Record<string, unknown>>((resolve) => {
    resolveAuth = resolve;
  });

  ws.on('message', (raw) => {
    const msg = JSON.parse(raw.toString('utf8')) as Record<string, unknown>;
    if (msg.type === 'auth') {
      resolveAuth(msg);
    } else if (typeof msg.seq === 'number') {
      frames.push(msg as unknown as WsEventFrame);
    }
  });

  await new Promise<void>((resolve, reject) => {
    ws.once('open', () => resolve());
    ws.once('error', (err) => reject(err));
  });

  ws.send(JSON.stringify(authPayload));
  const authReply = await authPromise;

  return {
    ws,
    authReply,
    frames,
    async waitForFrames(count: number, timeoutMs = 2000) {
      const deadline = Date.now() + timeoutMs;
      while (frames.length < count && Date.now() < deadline) {
        await sleep(20);
      }
      return frames;
    },
  };
}

describe('A1 Account State Machine & A4/B4 WebSocket', () => {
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
      'TRUNCATE TABLE sequence_run_steps, sequence_runs, sequences, messages, group_members, groups, system_events, refresh_tokens, auth_sessions CASCADE',
    );
    await pool.query(
      "UPDATE accounts SET status = 'idle', platform_user_id = NULL, rate_limited_until = NULL, version = 0",
    );
  });

  it('connects accounts, enforces transition matrix & CAS concurrency, and broadcasts monotonic WS events', async () => {
    const config = loadConfig({ DATABASE_URL: testDbUrl, GATEWAY_URL: gatewayUrl });
    const app = await buildApp({ config, pool });
    await app.listen({ port: 0, host: '127.0.0.1' });
    const addr = app.server.address() as AddressInfo;
    const wsUrl = `ws://127.0.0.1:${addr.port}/ws`;

    try {
      const adminToken = (
        await app.inject({
          method: 'POST',
          url: '/api/auth/login',
          payload: { username: 'admin', password: 'admin' },
        })
      ).json().accessToken as string;

      const viewerToken = (
        await app.inject({
          method: 'POST',
          url: '/api/auth/login',
          payload: { username: 'viewer', password: 'viewer' },
        })
      ).json().accessToken as string;

      // WS rejects bad token
      const badWs = await connectWsClient(wsUrl, { type: 'auth', accessToken: 'invalid-token' });
      expect(badWs.authReply).toEqual({ type: 'auth', success: false });
      badWs.ws.close();

      // WS accepts valid token
      const wsClient = await connectWsClient(wsUrl, { type: 'auth', accessToken: adminToken });
      expect(wsClient.authReply).toEqual({ type: 'auth', success: true });

      // Viewer cannot connect or transition
      const viewerConnect = await app.inject({
        method: 'POST',
        url: '/api/accounts/acc-1/connect',
        headers: { authorization: `Bearer ${viewerToken}` },
      });
      expect(viewerConnect.statusCode).toBe(403);
      expect(viewerConnect.json().error.code).toBe('FORBIDDEN');

      // Connect acc-1 -> online
      const conn = await app.inject({
        method: 'POST',
        url: '/api/accounts/acc-1/connect',
        headers: { authorization: `Bearer ${adminToken}` },
      });
      expect(conn.statusCode).toBe(200);
      expect(conn.json()).toEqual({ status: 'online', platformUserId: 'plat_acc-1' });

      // Error checks: 404, 409 ILLEGAL_TRANSITION (including self), 409 CAS_CONFLICT
      const notFound = await app.inject({
        method: 'POST',
        url: '/api/accounts/acc-999/transition',
        headers: { authorization: `Bearer ${adminToken}` },
        payload: { to: 'online', expectedFrom: 'idle' },
      });
      expect(notFound.statusCode).toBe(404);
      expect(notFound.json().error.code).toBe('ACCOUNT_NOT_FOUND');

      const selfIllegal = await app.inject({
        method: 'POST',
        url: '/api/accounts/acc-1/transition',
        headers: { authorization: `Bearer ${adminToken}` },
        payload: { to: 'online', expectedFrom: 'online' },
      });
      expect(selfIllegal.statusCode).toBe(409);
      expect(selfIllegal.json().error.code).toBe('ILLEGAL_TRANSITION');

      const casConflict = await app.inject({
        method: 'POST',
        url: '/api/accounts/acc-1/transition',
        headers: { authorization: `Bearer ${adminToken}` },
        payload: { to: 'online', expectedFrom: 'idle' },
      });
      expect(casConflict.statusCode).toBe(409);
      expect(casConflict.json().error.code).toBe('CAS_CONFLICT');

      // Concurrent CAS transitions: strictly one succeeds (200), one gets 409 CAS_CONFLICT
      const [r1, r2] = await Promise.all([
        app.inject({
          method: 'POST',
          url: '/api/accounts/acc-1/transition',
          headers: { authorization: `Bearer ${adminToken}` },
          payload: { to: 'disconnected', expectedFrom: 'online' },
        }),
        app.inject({
          method: 'POST',
          url: '/api/accounts/acc-1/transition',
          headers: { authorization: `Bearer ${adminToken}` },
          payload: { to: 'idle', expectedFrom: 'online' },
        }),
      ]);
      const statuses = [r1.statusCode, r2.statusCode].sort();
      expect(statuses).toEqual([200, 409]);
      const failed = r1.statusCode === 409 ? r1 : r2;
      expect(failed.json().error.code).toBe('CAS_CONFLICT');

      // Verify monotonic WS frames received
      await wsClient.waitForFrames(2);
      expect(wsClient.frames.length).toBeGreaterThanOrEqual(2);
      expect(wsClient.frames[0].type).toBe('account_status_changed');
      expect(wsClient.frames[1].seq).toBeGreaterThan(wsClient.frames[0].seq);

      // B4 disconnect & sinceSeq gap-fill
      const lastSeq = wsClient.frames[wsClient.frames.length - 1].seq;
      wsClient.ws.close();

      await app.inject({
        method: 'POST',
        url: '/api/accounts/acc-2/connect',
        headers: { authorization: `Bearer ${adminToken}` },
      });
      await app.inject({
        method: 'POST',
        url: '/api/accounts/acc-2/transition',
        headers: { authorization: `Bearer ${adminToken}` },
        payload: { to: 'disconnected', expectedFrom: 'online' },
      });

      const reconnected = await connectWsClient(wsUrl, {
        type: 'auth',
        accessToken: adminToken,
        sinceSeq: lastSeq,
      });
      expect(reconnected.authReply).toEqual({ type: 'auth', success: true });
      await reconnected.waitForFrames(2);
      expect(reconnected.frames.map((f) => f.payload)).toEqual([
        { accountId: 'acc-2', from: 'idle', to: 'online' },
        { accountId: 'acc-2', from: 'online', to: 'disconnected' },
      ]);
      expect(reconnected.frames[0].seq).toBeGreaterThan(lastSeq);
      expect(reconnected.frames[1].seq).toBeGreaterThan(reconnected.frames[0].seq);
      reconnected.ws.close();
    } finally {
      await app.close();
    }
  });

  it('atomically cascades terminal state side effects and ignores duplicate external terminal events', async () => {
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

      await app.inject({
        method: 'POST',
        url: '/api/accounts/acc-1/connect',
        headers: { authorization: `Bearer ${adminToken}` },
      });
      await app.inject({
        method: 'POST',
        url: '/api/accounts/acc-2/connect',
        headers: { authorization: `Bearer ${adminToken}` },
      });

      // Seed a group, membership, queued outbound message, and pending sequence step for acc-2
      await pool.query(
        "INSERT INTO groups (id, gateway_group_id, status, creator_account_id) VALUES ('g-1', 'gw-g-1', 'active', 'acc-1')",
      );
      await pool.query(
        `INSERT INTO group_members (group_id, platform_user_id, account_id, role)
         VALUES ('g-1', 'plat_acc-1', 'acc-1', 'creator'), ('g-1', 'plat_acc-2', 'acc-2', 'admin')`,
      );
      await pool.query(
        `INSERT INTO messages (group_id, client_msg_id, sender_account_id, sender_platform_user_id, is_own, text, sent_at, delivery_status)
         VALUES ('g-1', 'cm-queued-1', 'acc-2', 'plat_acc-2', true, 'hello', NOW(), 'queued')`,
      );
      await pool.query(
        "INSERT INTO sequences (id, name, steps) VALUES ('seq-1', 'test', '[]'::jsonb)",
      );
      await pool.query(
        "INSERT INTO sequence_runs (id, group_id, sequence_id, status) VALUES ('srun-1', 'g-1', 'seq-1', 'running')",
      );
      await pool.query(
        `INSERT INTO sequence_run_steps (run_id, step_index, account_role, account_id, text_template, rendered_text, delay_seconds, status, client_msg_id)
         VALUES ('srun-1', 1, 'admin', 'acc-2', 'hi', 'hi', 5, 'pending', 'cm-queued-1')`,
      );

      // Transition acc-2 -> suspended
      const res = await app.inject({
        method: 'POST',
        url: '/api/accounts/acc-2/transition',
        headers: { authorization: `Bearer ${adminToken}` },
        payload: { to: 'suspended', expectedFrom: 'online' },
      });
      expect(res.statusCode).toBe(200);
      expect(res.json()).toEqual({ status: 'suspended' });

      // Verify all atomic side effects
      const members = await pool.query('SELECT account_id FROM group_members WHERE group_id = $1', ['g-1']);
      expect(members.rows.map((r) => r.account_id)).toEqual(['acc-1']);

      const msg = await pool.query(
        'SELECT delivery_status, fail_code FROM messages WHERE client_msg_id = $1',
        ['cm-queued-1'],
      );
      expect(msg.rows[0]).toEqual({ delivery_status: 'cancelled', fail_code: 'ACCOUNT_TERMINAL' });

      const step = await pool.query(
        'SELECT status, sent_at FROM sequence_run_steps WHERE run_id = $1 AND step_index = 1',
        ['srun-1'],
      );
      expect(step.rows[0].status).toBe('skipped');
      expect(step.rows[0].sent_at).not.toBeNull();

      const events = await pool.query('SELECT type, payload FROM system_events ORDER BY seq ASC');
      expect(events.rows.some((e) => e.type === 'account_terminal' && e.payload.accountId === 'acc-2')).toBe(
        true,
      );

      // Reconnecting terminal account is illegal
      const reconn = await app.inject({
        method: 'POST',
        url: '/api/accounts/acc-2/connect',
        headers: { authorization: `Bearer ${adminToken}` },
      });
      expect(reconn.statusCode).toBe(409);
      expect(reconn.json().error.code).toBe('ILLEGAL_TRANSITION');

      // Duplicate external terminal entry is silently ignored
      const countBefore = events.rows.length;
      const changed = await app.accountService.markTerminalFromExternal('acc-2', 'suspended');
      expect(changed).toBe(false);
      const countAfter = (await pool.query('SELECT COUNT(*)::int AS c FROM system_events')).rows[0].c;
      expect(countAfter).toBe(countBefore);
    } finally {
      await app.close();
    }
  });

  it('auto-recovers rate_limited accounts after expiry, respects manual disconnect, and recovers after restart', async () => {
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

      await app.inject({
        method: 'POST',
        url: '/api/accounts/acc-3/connect',
        headers: { authorization: `Bearer ${adminToken}` },
      });
      await app.inject({
        method: 'POST',
        url: '/api/accounts/acc-4/connect',
        headers: { authorization: `Bearer ${adminToken}` },
      });

      // Mark acc-3 rate_limited for 0.25s and refresh deadline (not a transition)
      await app.accountService.markRateLimited('acc-3', 0.25);
      await app.accountService.markRateLimited('acc-3', 0.25);

      // Mark acc-4 rate_limited for 0.25s, then manually disconnect BEFORE expiry
      await app.accountService.markRateLimited('acc-4', 0.25);
      const disc = await app.inject({
        method: 'POST',
        url: '/api/accounts/acc-4/transition',
        headers: { authorization: `Bearer ${adminToken}` },
        payload: { to: 'disconnected', expectedFrom: 'rate_limited' },
      });
      expect(disc.statusCode).toBe(200);

      // Wait for expiry + recovery tick
      await sleep(550);

      const accounts = await app.accountService.listAccounts();
      const acc3 = accounts.find((a) => a.id === 'acc-3')!;
      const acc4 = accounts.find((a) => a.id === 'acc-4')!;
      expect(acc3.status).toBe('online');
      expect(acc3.rateLimitedUntil).toBeNull();
      expect(acc4.status).toBe('disconnected');
    } finally {
      await app.close();
    }

    // Restart recovery: acc-5 expired while server was down -> recovered on boot
    await pool.query(
      "UPDATE accounts SET status = 'rate_limited', rate_limited_until = NOW() - INTERVAL '1 second' WHERE id = 'acc-5'",
    );
    const app2 = await buildApp({ config, pool });
    try {
      await sleep(250);
      const accounts = await app2.accountService.listAccounts();
      const acc5 = accounts.find((a) => a.id === 'acc-5')!;
      expect(acc5.status).toBe('online');
      expect(acc5.rateLimitedUntil).toBeNull();
    } finally {
      await app2.close();
    }
  });
});
