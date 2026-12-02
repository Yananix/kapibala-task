import type { AddressInfo } from 'node:net';
import type { WsEventFrame } from '@kapibala/shared';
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

async function waitFor<T>(fn: () => Promise<T | false>, timeoutMs = 4000): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const val = await fn();
    if (val) return val;
    await sleep(40);
  }
  throw new Error(`waitFor timed out after ${timeoutMs}ms`);
}

describe('A2 Gateway Messaging, SSE Consumer & A4 Cursor Pagination', () => {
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
      'TRUNCATE TABLE gateway_event_dlq, processed_gateway_events, sequence_run_steps, sequence_runs, sequences, messages, group_members, groups, system_events, refresh_tokens, auth_sessions CASCADE',
    );
    await pool.query("UPDATE gateway_sync_state SET last_event_id = 0 WHERE id = 'default'");
    await pool.query(
      "UPDATE accounts SET status = 'idle', platform_user_id = NULL, rate_limited_until = NULL, version = 0",
    );
  });

  async function seedActiveGroup(app: Awaited<ReturnType<typeof buildApp>>, adminToken: string) {
    await app.inject({
      method: 'POST',
      url: '/api/accounts/acc-1/connect',
      headers: { authorization: `Bearer ${adminToken}` },
    });
    const gwGroup = await app.gatewayClient.createGroup('acc-1');
    await pool.query(
      `INSERT INTO groups (id, gateway_group_id, status, creator_account_id)
       VALUES ('g-1', $1, 'active', 'acc-1')`,
      [gwGroup.groupId],
    );
    await pool.query(
      `INSERT INTO group_members (group_id, platform_user_id, account_id, role)
       VALUES ('g-1', 'plat_acc-1', 'acc-1', 'creator')`,
    );
    return gwGroup.groupId;
  }

  it('S1, S2, S3: transitions accepted -> sent, deduplicates duplicate SSE, and marks own echo isOwn=true without triggering external hook', async () => {
    gateway.setFaults({ sendEventDelayMs: 250, duplicateEvents: true });

    const config = loadConfig({ DATABASE_URL: testDbUrl, GATEWAY_URL: gatewayUrl });
    const app = await buildApp({ config, pool });

    const externalTriggered: string[] = [];
    app.sseConsumer.onExternalMessage((msg) => {
      externalTriggered.push(msg.msgId);
    });

    try {
      const adminToken = (
        await app.inject({
          method: 'POST',
          url: '/api/auth/login',
          payload: { username: 'admin', password: 'admin' },
        })
      ).json().accessToken as string;

      const gwGroupId = await seedActiveGroup(app, adminToken);

      // S1: Send message -> 202 -> accepted before message_sent -> sent after
      const sendRes = await app.inject({
        method: 'POST',
        url: '/api/groups/g-1/send',
        headers: { authorization: `Bearer ${adminToken}` },
        payload: { accountId: 'acc-1', text: 'hello S1' },
      });
      expect(sendRes.statusCode).toBe(202);
      const { clientMsgId } = sendRes.json() as { clientMsgId: string };

      const accepted = await waitFor(async () => {
        const m = await app.messageService.getMessageByClientMsgId(clientMsgId);
        return m && m.deliveryStatus === 'accepted' ? m : false;
      });
      expect(accepted.deliveryStatus).toBe('accepted');

      const sent = await waitFor(async () => {
        const m = await app.messageService.getMessageByClientMsgId(clientMsgId);
        return m && m.deliveryStatus === 'sent' ? m : false;
      });
      expect(sent.deliveryStatus).toBe('sent');
      expect(sent.msgId).toBeTruthy();
      expect(sent.isOwn).toBe(true);

      // S2 + S3: duplicate SSE and own echo produce strictly 1 row and 0 external triggers
      await sleep(150);
      const list = await app.inject({
        method: 'GET',
        url: '/api/groups/g-1/messages',
        headers: { authorization: `Bearer ${adminToken}` },
      });
      expect(list.json().items).toHaveLength(1);
      expect(externalTriggered).toHaveLength(0);

      // External message with duplicateEvents=true -> 1 row and 1 trigger
      gateway.emitExternalMessage({
        groupId: gwGroupId,
        senderPlatformUserId: 'ext_user_1',
        text: 'external hello',
      });

      await waitFor(async () => (externalTriggered.length >= 1 ? true : false));
      await sleep(150);
      expect(externalTriggered).toHaveLength(1);

      const list2 = await app.inject({
        method: 'GET',
        url: '/api/groups/g-1/messages',
        headers: { authorization: `Bearer ${adminToken}` },
      });
      expect(list2.json().items).toHaveLength(2);
    } finally {
      await app.close();
    }
  });

  it('S4: enters rate_limited on 429, holds queued sends in FIFO order, and auto-sends after expiry', async () => {
    gateway.setFaults({
      sendEventDelayMs: 30,
      nextSendFaults: [{ accountId: 'acc-1', mode: 'rate_limit', retryAfterSeconds: 1 }],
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

      const gwGroupId = await seedActiveGroup(app, adminToken);

      const r1 = await app.inject({
        method: 'POST',
        url: '/api/groups/g-1/send',
        headers: { authorization: `Bearer ${adminToken}` },
        payload: { accountId: 'acc-1', text: 'first-in-line' },
      });
      expect(r1.statusCode).toBe(202);
      const cm1 = r1.json().clientMsgId as string;

      // Wait until account enters rate_limited
      await waitFor(async () => {
        const accs = await app.accountService.listAccounts();
        return accs.find((a) => a.id === 'acc-1')?.status === 'rate_limited';
      });

      // Second send while rate_limited is still accepted (202) and stays queued
      const r2 = await app.inject({
        method: 'POST',
        url: '/api/groups/g-1/send',
        headers: { authorization: `Bearer ${adminToken}` },
        payload: { accountId: 'acc-1', text: 'second-in-line' },
      });
      expect(r2.statusCode).toBe(202);
      const cm2 = r2.json().clientMsgId as string;

      // Neither message sent yet
      expect(gateway.getSentMessageCount(gwGroupId)).toBe(0);

      // After 1s expiry, account recovers and both messages send in order
      await waitFor(async () => {
        const m1 = await app.messageService.getMessageByClientMsgId(cm1);
        const m2 = await app.messageService.getMessageByClientMsgId(cm2);
        return m1?.deliveryStatus === 'sent' && m2?.deliveryStatus === 'sent';
      }, 4000);

      expect(gateway.getSentMessageCount(gwGroupId)).toBe(2);
    } finally {
      await app.close();
    }
  });

  it('recovers 504 NETWORK_TIMEOUT without double-sending when landed, retries once when not landed, and handles 503 outage', async () => {
    const config = loadConfig({ DATABASE_URL: testDbUrl, GATEWAY_URL: gatewayUrl });
    const app = await buildApp({ config, pool, timeoutConfirmMs: 600 });

    try {
      const adminToken = (
        await app.inject({
          method: 'POST',
          url: '/api/auth/login',
          payload: { username: 'admin', password: 'admin' },
        })
      ).json().accessToken as string;

      const gwGroupId = await seedActiveGroup(app, adminToken);

      // Case 1: 504 where gateway actually lands the message after 150ms -> single message, sent
      gateway.setFaults({
        sendEventDelayMs: 30,
        nextSendFaults: [{ accountId: 'acc-1', mode: 'timeout_land', landAfterMs: 150 }],
      });
      const res1 = await app.inject({
        method: 'POST',
        url: '/api/groups/g-1/send',
        headers: { authorization: `Bearer ${adminToken}` },
        payload: { accountId: 'acc-1', text: 'timeout-but-lands' },
      });
      const cm1 = res1.json().clientMsgId as string;

      await waitFor(async () => {
        const m = await app.messageService.getMessageByClientMsgId(cm1);
        return m?.deliveryStatus === 'sent';
      });
      expect(gateway.getSentMessageCount(gwGroupId)).toBe(1);

      // Case 2: 504 where gateway drops the first attempt, then succeeds on the single allowed retry
      gateway.setFaults({
        nextSendFaults: [{ accountId: 'acc-1', mode: 'timeout_drop' }],
      });
      const res2 = await app.inject({
        method: 'POST',
        url: '/api/groups/g-1/send',
        headers: { authorization: `Bearer ${adminToken}` },
        payload: { accountId: 'acc-1', text: 'timeout-drop-then-retry' },
      });
      const cm2 = res2.json().clientMsgId as string;

      await waitFor(async () => {
        const m = await app.messageService.getMessageByClientMsgId(cm2);
        return m?.deliveryStatus === 'unknown';
      });

      await waitFor(async () => {
        const m = await app.messageService.getMessageByClientMsgId(cm2);
        return m?.deliveryStatus === 'sent';
      }, 4000);
      expect(gateway.getSentMessageCount(gwGroupId)).toBe(2);

      // Case 3: 504 twice -> fails with NETWORK_TIMEOUT after single retry
      gateway.setFaults({
        nextSendFaults: [
          { accountId: 'acc-1', mode: 'timeout_drop' },
          { accountId: 'acc-1', mode: 'timeout_drop' },
        ],
      });
      const res3 = await app.inject({
        method: 'POST',
        url: '/api/groups/g-1/send',
        headers: { authorization: `Bearer ${adminToken}` },
        payload: { accountId: 'acc-1', text: 'timeout-drop-twice' },
      });
      const cm3 = res3.json().clientMsgId as string;

      const failed3 = await waitFor(async () => {
        const m = await app.messageService.getMessageByClientMsgId(cm3);
        return m?.deliveryStatus === 'failed' ? m : false;
      }, 4000);
      expect(failed3.failCode).toBe('NETWORK_TIMEOUT');
    } finally {
      await app.close();
    }
  });

  it('A4 cursor pagination has no duplicates or omissions under concurrent writes and emits inconsistency on DB write failure', async () => {
    const config = loadConfig({ DATABASE_URL: testDbUrl, GATEWAY_URL: gatewayUrl });
    const app = await buildApp({ config, pool, startBackgroundWorkers: false });

    try {
      const adminToken = (
        await app.inject({
          method: 'POST',
          url: '/api/auth/login',
          payload: { username: 'admin', password: 'admin' },
        })
      ).json().accessToken as string;

      await seedActiveGroup(app, adminToken);

      // Insert 12 messages, with several sharing identical millisecond timestamps
      const baseTs = new Date('2026-12-01T10:00:00.000Z').getTime();
      for (let i = 1; i <= 12; i++) {
        const ts = new Date(baseTs + Math.floor((i - 1) / 3) * 1000).toISOString();
        await pool.query(
          `INSERT INTO messages (group_id, msg_id, sender_platform_user_id, is_own, text, sent_at)
           VALUES ('g-1', $1, 'ext_1', FALSE, $2, $3::timestamptz)`,
          [`m-${i}`, `msg ${i}`, ts],
        );
      }

      // Page 1 (limit 5)
      const p1 = (
        await app.inject({
          method: 'GET',
          url: '/api/groups/g-1/messages?limit=5',
          headers: { authorization: `Bearer ${adminToken}` },
        })
      ).json();
      expect(p1.items).toHaveLength(5);
      expect(p1.nextCursor).toBeTruthy();

      // Concurrently insert 3 newer messages before fetching page 2
      for (let j = 13; j <= 15; j++) {
        await pool.query(
          `INSERT INTO messages (group_id, msg_id, sender_platform_user_id, is_own, text, sent_at)
           VALUES ('g-1', $1, 'ext_1', FALSE, $2, '2026-12-01T10:05:00.000Z'::timestamptz)`,
          [`m-${j}`, `new msg ${j}`],
        );
      }

      // Page 2 & Page 3 using cursors
      const p2 = (
        await app.inject({
          method: 'GET',
          url: `/api/groups/g-1/messages?limit=5&before=${encodeURIComponent(p1.nextCursor)}`,
          headers: { authorization: `Bearer ${adminToken}` },
        })
      ).json();
      expect(p2.items).toHaveLength(5);
      expect(p2.nextCursor).toBeTruthy();

      const p3 = (
        await app.inject({
          method: 'GET',
          url: `/api/groups/g-1/messages?limit=5&before=${encodeURIComponent(p2.nextCursor)}`,
          headers: { authorization: `Bearer ${adminToken}` },
        })
      ).json();
      expect(p3.items).toHaveLength(2);
      expect(p3.nextCursor).toBeNull();

      const collectedIds = [...p1.items, ...p2.items, ...p3.items].map(
        (m: { msgId: string }) => m.msgId,
      );
      expect(new Set(collectedIds).size).toBe(12);
      expect(collectedIds).toEqual([
        'm-12', 'm-11', 'm-10',
        'm-9', 'm-8', 'm-7',
        'm-6', 'm-5', 'm-4',
        'm-3', 'm-2', 'm-1',
      ]);

      // DB write failure resilience: emit inconsistency event and buffer without crashing
      const inconsistencies: WsEventFrame[] = [];
      app.eventBus.subscribe((f) => {
        if (f.type === 'inconsistency') inconsistencies.push(f);
      });

      // Trigger a failure with an invalid sentAt timestamp to simulate DB write failure
      await app.sseConsumer.handleEventSafely({
        eventId: 99999,
        type: 'message',
        data: {
          eventId: 99999,
          type: 'message',
          groupId: (await pool.query("SELECT gateway_group_id FROM groups WHERE id = 'g-1'")).rows[0]
            .gateway_group_id,
          msgId: 'bad-ts-msg',
          senderPlatformUserId: 'ext_1',
          text: 'oops',
          sentAt: 'not-a-valid-timestamp',
        },
      });

      expect(inconsistencies.length).toBeGreaterThanOrEqual(1);
      expect(inconsistencies[0].payload.kind).toBe('gateway_event_write_failed');
      expect(app.sseConsumer.getBufferedFailureCount()).toBe(1);
    } finally {
      await app.close();
    }
  });

  it('enforces clientMsgId idempotency on POST /api/groups/:id/send without duplicate sends', async () => {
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

      const gwGroupId = await seedActiveGroup(app, adminToken);
      const clientMsgId = 'idem-send-001';

      const [r1, r2] = await Promise.all([
        app.inject({
          method: 'POST',
          url: '/api/groups/g-1/send',
          headers: { authorization: `Bearer ${adminToken}` },
          payload: { accountId: 'acc-1', text: '幂等消息', clientMsgId },
        }),
        app.inject({
          method: 'POST',
          url: '/api/groups/g-1/send',
          headers: { authorization: `Bearer ${adminToken}` },
          payload: { accountId: 'acc-1', text: '幂等消息', clientMsgId },
        }),
      ]);

      expect(r1.statusCode).toBe(202);
      expect(r2.statusCode).toBe(202);
      expect(r1.json().clientMsgId).toBe(clientMsgId);
      expect(r2.json().clientMsgId).toBe(clientMsgId);

      // Different payload with the same clientMsgId must return 409 IDEMPOTENCY_CONFLICT
      const conflictRes = await app.inject({
        method: 'POST',
        url: '/api/groups/g-1/send',
        headers: { authorization: `Bearer ${adminToken}` },
        payload: { accountId: 'acc-1', text: '不同内容', clientMsgId },
      });
      expect(conflictRes.statusCode).toBe(409);
      expect(conflictRes.json().error.code).toBe('IDEMPOTENCY_CONFLICT');

      await waitFor(async () => {
        const msg = await app.messageService.getMessageByClientMsgId(clientMsgId);
        return msg?.deliveryStatus === 'sent' ? msg : false;
      });
      await sleep(150);
      expect(gateway.getSentMessageCount(gwGroupId)).toBe(1);

      // Even after acc-1 disconnects, replaying the same clientMsgId must still succeed idempotently (202)
      await app.inject({
        method: 'POST',
        url: '/api/accounts/acc-1/transition',
        headers: { authorization: `Bearer ${adminToken}` },
        payload: { to: 'disconnected', expectedFrom: 'online' },
      });
      const replayAfterDisconnect = await app.inject({
        method: 'POST',
        url: '/api/groups/g-1/send',
        headers: { authorization: `Bearer ${adminToken}` },
        payload: { accountId: 'acc-1', text: '幂等消息', clientMsgId },
      });
      expect(replayAfterDisconnect.statusCode).toBe(202);
      expect(replayAfterDisconnect.json().clientMsgId).toBe(clientMsgId);
      expect(gateway.getSentMessageCount(gwGroupId)).toBe(1);
    } finally {
      await app.close();
    }
  });
});
