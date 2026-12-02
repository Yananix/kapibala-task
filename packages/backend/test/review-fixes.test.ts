import { randomUUID } from 'node:crypto';
import type { AddressInfo } from 'node:net';
import pg from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import WebSocket from 'ws';
import { createMockAgent, type MockAgentController } from '../../mock-agent/src/index.js';
import { createMockGateway, type MockGatewayController } from '../../mock-gateway/src/index.js';
import { AGENT_TOOLS, AgentService } from '../src/agent/agent-service.js';
import { buildApp } from '../src/app.js';
import { loadConfig } from '../src/config.js';
import { runMigrations } from '../src/db/migrator.js';
import { createPool } from '../src/db/pool.js';
import { publishPendingSystemEvents } from '../src/events/event-bus.js';
import { GatewayClient, GatewayError } from '../src/gateway/client.js';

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

describe('Technical Review Fixes (F1-F12)', () => {
  let pool: pg.Pool;
  let gateway: MockGatewayController;
  let gatewayUrl: string;
  let mockAgent: MockAgentController;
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

    mockAgent = createMockAgent();
    await mockAgent.app.listen({ port: 0, host: '127.0.0.1' });
    agentUrl = `http://127.0.0.1:${(mockAgent.app.server.address() as AddressInfo).port}`;
  });

  afterAll(async () => {
    if (mockAgent) await mockAgent.app.close();
    if (gateway) await gateway.app.close();
    if (pool) await pool.end();
  });

  beforeEach(async () => {
    gateway.reset();
    mockAgent.reset();
    await pool.query(
      'TRUNCATE TABLE group_member_event_watermarks, agent_tool_executions, agent_idempotency_keys, agent_pending_messages, agent_run_steps, agent_runs, jobs, gateway_event_dlq, processed_gateway_events, sequence_run_steps, sequence_runs, sequences, messages, group_members, groups, system_events, refresh_tokens, auth_sessions CASCADE',
    );
    await pool.query("UPDATE gateway_sync_state SET last_event_id = 0 WHERE id = 'default'");
    await pool.query(
      "UPDATE accounts SET status = 'idle', platform_user_id = NULL, rate_limited_until = NULL, version = 0",
    );
  });

  async function loginAdmin(app: Awaited<ReturnType<typeof buildApp>>) {
    const res = await app.inject({
      method: 'POST',
      url: '/api/auth/login',
      payload: { username: 'admin', password: 'admin' },
    });
    expect(res.statusCode).toBe(200);
    const body = res.json() as { accessToken: string };
    const cookie = res.cookies.find((c) => c.name === 'refresh_token')?.value ?? '';
    return { accessToken: body.accessToken, refreshCookie: cookie };
  }

  it('F1: delayed own echo with identical text never hijacks a newer queued outbound message', async () => {
    const config = loadConfig({ DATABASE_URL: testDbUrl, GATEWAY_URL: gatewayUrl, AGENT_URL: agentUrl });
    const app = await buildApp({ config, pool, startBackgroundWorkers: false });
    try {
      const { accessToken } = await loginAdmin(app);
      await app.inject({
        method: 'POST',
        url: '/api/accounts/acc-1/connect',
        headers: { authorization: `Bearer ${accessToken}` },
      });
      const gwGroup = await app.gatewayClient.createGroup('acc-1');
      const groupId = randomUUID();
      await pool.query(
        `INSERT INTO groups (id, gateway_group_id, status, creator_account_id)
         VALUES ($1, $2, 'active', 'acc-1')`,
        [groupId, gwGroup.groupId],
      );
      await pool.query(
        `INSERT INTO group_members (group_id, platform_user_id, account_id, role)
         VALUES ($1, 'plat_acc-1', 'acc-1', 'creator')`,
        [groupId],
      );

      // Enqueue a brand-new outbound message with text "same-text"
      const queued = await app.messageService.enqueueSend({
        groupId,
        accountId: 'acc-1',
        text: 'same-text',
      });

      // Simulate an older own-message echo arriving with identical text and a historical msgId
      const client = await pool.connect();
      try {
        await client.query('BEGIN');
        await app.messageService.handleInboundMessageEventInTx(client, {
          gatewayGroupId: gwGroup.groupId,
          msgId: 'old-msg-1',
          senderPlatformUserId: 'plat_acc-1',
          text: 'same-text',
          sentAt: new Date(Date.now() - 5000).toISOString(),
        });
        await client.query('COMMIT');
      } finally {
        client.release();
      }

      // The outbound message must remain untouched (still queued/accepted, msg_id IS NULL)
      const qRow = await pool.query<{ delivery_status: string; msg_id: string | null }>(
        'SELECT delivery_status, msg_id FROM messages WHERE client_msg_id = $1',
        [queued.clientMsgId],
      );
      expect(['queued', 'accepted']).toContain(qRow.rows[0]?.delivery_status);
      expect(qRow.rows[0]?.msg_id).toBeNull();

      // Now simulate echo arriving BEFORE message_sent for the actual queued message
      const c2 = await pool.connect();
      try {
        await c2.query('BEGIN');
        await app.messageService.handleInboundMessageEventInTx(c2, {
          gatewayGroupId: gwGroup.groupId,
          msgId: 'new-msg-2',
          senderPlatformUserId: 'plat_acc-1',
          text: 'same-text',
          sentAt: new Date().toISOString(),
        });
        await app.messageService.handleMessageSentEventInTx(c2, {
          clientMsgId: queued.clientMsgId,
          msgId: 'new-msg-2',
          sentAt: new Date().toISOString(),
        });
        await c2.query('COMMIT');
      } finally {
        c2.release();
      }

      // After merge, exactly one row exists for new-msg-2 and it carries queued.clientMsgId
      const merged = await pool.query<{ client_msg_id: string | null; delivery_status: string }>(
        'SELECT client_msg_id, delivery_status FROM messages WHERE msg_id = $1',
        ['new-msg-2'],
      );
      expect(merged.rows).toHaveLength(1);
      expect(merged.rows[0]).toEqual({ client_msg_id: queued.clientMsgId, delivery_status: 'sent' });
    } finally {
      await app.close();
    }
  });

  it('F2: out-of-order member_joined does not resurrect left member & persisted DLQ replays on flush', async () => {
    const config = loadConfig({ DATABASE_URL: testDbUrl, GATEWAY_URL: gatewayUrl, AGENT_URL: agentUrl });
    const app = await buildApp({ config, pool, startBackgroundWorkers: false });
    try {
      const groupId = randomUUID();
      await pool.query(
        `INSERT INTO groups (id, gateway_group_id, status, creator_account_id)
         VALUES ($1, 'gw-f2', 'active', 'acc-1')`,
        [groupId],
      );

      // Process newer member_left (eventId 20) first, then older member_joined (eventId 10)
      await app.sseConsumer.handleEventSafely({
        eventId: 20,
        type: 'member_left',
        data: { groupId: 'gw-f2', platformUserId: 'ext-user-9' },
      });
      await app.sseConsumer.handleEventSafely({
        eventId: 10,
        type: 'member_joined',
        data: { groupId: 'gw-f2', platformUserId: 'ext-user-9' },
      });

      const members = await pool.query(
        'SELECT platform_user_id FROM group_members WHERE group_id = $1 AND platform_user_id = $2',
        [groupId, 'ext-user-9'],
      );
      expect(members.rows).toHaveLength(0);

      // Persist an unresolved DLQ row (simulating restart after transient DB failure) and flush
      await pool.query(
        `INSERT INTO gateway_event_dlq (event_id, event_type, payload, error_message)
         VALUES (25, 'member_joined', $1::jsonb, 'simulated outage')`,
        [JSON.stringify({ groupId: 'gw-f2', platformUserId: 'ext-user-10' })],
      );
      await app.sseConsumer.flushFailedBuffer();

      const replayedMember = await pool.query(
        'SELECT platform_user_id FROM group_members WHERE group_id = $1 AND platform_user_id = $2',
        [groupId, 'ext-user-10'],
      );
      expect(replayedMember.rows).toHaveLength(1);

      const dlqStatus = await pool.query<{ resolved_at: Date | null }>(
        'SELECT resolved_at FROM gateway_event_dlq WHERE event_id = 25',
      );
      expect(dlqStatus.rows[0]?.resolved_at).not.toBeNull();
    } finally {
      await app.close();
    }
  });

  it('F3: running create_group job is resumed across restart via persisted job state', async () => {
    const config = loadConfig({ DATABASE_URL: testDbUrl, GATEWAY_URL: gatewayUrl, AGENT_URL: agentUrl });
    const app = await buildApp({ config, pool, startBackgroundWorkers: true });
    try {
      const { accessToken } = await loginAdmin(app);
      await app.inject({
        method: 'POST',
        url: '/api/accounts/acc-1/connect',
        headers: { authorization: `Bearer ${accessToken}` },
      });
      await app.inject({
        method: 'POST',
        url: '/api/accounts/acc-2/connect',
        headers: { authorization: `Bearer ${accessToken}` },
      });

      // Seed a create_group job stuck in 'running' state (as if process crashed mid-flight)
      const jobId = randomUUID();
      await pool.query(
        `INSERT INTO jobs (id, type, status, payload, state)
         VALUES ($1, 'create_group', 'running', $2::jsonb, '{}'::jsonb)`,
        [
          jobId,
          JSON.stringify({
            creatorAccountId: 'acc-1',
            memberAccountIds: ['acc-2'],
          }),
        ],
      );

      await app.groupService.resumeRunningJobs();

      const job = await waitFor(async () => {
        const j = await app.groupService.getJob(jobId);
        return j.status === 'finished' ? j : false;
      }, 5000);
      expect(job.status).toBe('finished');
      expect(job.groupId).toBeTruthy();
    } finally {
      await app.close();
    }
  });

  it('F4: orphan accepted sequence step self-heals and already-sent step advances run', async () => {
    const config = loadConfig({ DATABASE_URL: testDbUrl, GATEWAY_URL: gatewayUrl, AGENT_URL: agentUrl });
    const app = await buildApp({ config, pool, startBackgroundWorkers: false });
    try {
      const { accessToken } = await loginAdmin(app);
      await app.inject({
        method: 'POST',
        url: '/api/accounts/acc-1/connect',
        headers: { authorization: `Bearer ${accessToken}` },
      });
      const gwGroup = await app.gatewayClient.createGroup('acc-1');
      const groupId = randomUUID();
      await pool.query(
        `INSERT INTO groups (id, gateway_group_id, status, creator_account_id)
         VALUES ($1, $2, 'active', 'acc-1')`,
        [groupId, gwGroup.groupId],
      );
      await pool.query(
        `INSERT INTO group_members (group_id, platform_user_id, account_id, role)
         VALUES ($1, 'plat_acc-1', 'acc-1', 'admin')`,
        [groupId],
      );

      const seqId = randomUUID();
      const runId = randomUUID();
      await pool.query(
        `INSERT INTO sequences (id, name, steps) VALUES ($1, 'F4 Seq', '[]'::jsonb)`,
        [seqId],
      );
      await pool.query(
        `INSERT INTO sequence_runs (id, sequence_id, group_id, status, vars, current_step_index)
         VALUES ($1, $2, $3, 'running', '{}'::jsonb, 1)`,
        [runId, seqId, groupId],
      );
      // Step 1 is already 'sent' (simulating crash before current_step_index advanced)
      await pool.query(
        `INSERT INTO sequence_run_steps (run_id, step_index, account_role, account_id, text_template, rendered_text, delay_seconds, status, scheduled_at, sent_at)
         VALUES ($1, 1, 'admin', 'acc-1', 'step 1', 'step 1', 0, 'sent', NOW() - INTERVAL '1 second', NOW())`,
        [runId],
      );
      // Step 2 is 'accepted' with an orphan client_msg_id that has NO row in messages
      await pool.query(
        `INSERT INTO sequence_run_steps (run_id, step_index, account_role, account_id, text_template, rendered_text, delay_seconds, status, scheduled_at, client_msg_id)
         VALUES ($1, 2, 'admin', 'acc-1', 'step 2', 'step 2', 0, 'accepted', NOW() - INTERVAL '1 second', 'orphan-client-msg-id')`,
        [runId],
      );

      // First tick advances past already-sent step 1 -> step 2
      await app.sequenceService.tick();
      const afterFirst = await pool.query<{ current_step_index: number }>(
        'SELECT current_step_index FROM sequence_runs WHERE id = $1',
        [runId],
      );
      expect(afterFirst.rows[0]?.current_step_index).toBe(2);

      // Second tick detects orphan accepted step 2 (missing messages row) and resets it to pending
      await app.sequenceService.tick();
      const step2Reset = await pool.query<{ status: string; client_msg_id: string | null }>(
        'SELECT status, client_msg_id FROM sequence_run_steps WHERE run_id = $1 AND step_index = 2',
        [runId],
      );
      expect(step2Reset.rows[0]?.status).toBe('pending');
      expect(step2Reset.rows[0]?.client_msg_id).toBeNull();

      // Third tick re-enqueues step 2 with a fresh client_msg_id
      await app.sequenceService.tick();
      const step2Enqueued = await pool.query<{ status: string; client_msg_id: string | null }>(
        'SELECT status, client_msg_id FROM sequence_run_steps WHERE run_id = $1 AND step_index = 2',
        [runId],
      );
      expect(step2Enqueued.rows[0]?.client_msg_id).not.toBe('orphan-client-msg-id');
      expect(step2Enqueued.rows[0]?.client_msg_id).toBeTruthy();
    } finally {
      await app.close();
    }
  });

  it('F5 & F10: multi-instance agent lease blocks concurrent claim & multi-byte UTF-8 truncation is exact', async () => {
    const config = loadConfig({ DATABASE_URL: testDbUrl, GATEWAY_URL: gatewayUrl, AGENT_URL: agentUrl });
    const app = await buildApp({ config, pool, startBackgroundWorkers: false });
    try {
      const groupId = randomUUID();
      await pool.query(
        `INSERT INTO groups (id, gateway_group_id, status, creator_account_id, agent_enabled)
         VALUES ($1, 'gw-f5', 'active', 'acc-1', TRUE)`,
        [groupId],
      );
      const runId = randomUUID();
      // Insert a running agent run held by another instance with a valid future lease
      await pool.query(
        `INSERT INTO agent_runs (id, group_id, status, lease_owner, lease_until)
         VALUES ($1, $2, 'running', 'other-instance-1', NOW() + INTERVAL '60 seconds')`,
        [runId, groupId],
      );

      // Create a second AgentService instance and attempt resumeRunningRuns
      const secondAgent = new AgentService({
        pool,
        agentUrl,
        gateway: app.gatewayClient,
        messageService: app.messageService,
        eventBus: app.eventBus,
      });
      await secondAgent.resumeRunningRuns();

      // Lease owner must remain 'other-instance-1' (second instance did NOT steal the run)
      const row = await pool.query<{ lease_owner: string }>(
        'SELECT lease_owner FROM agent_runs WHERE id = $1',
        [runId],
      );
      expect(row.rows[0]?.lease_owner).toBe('other-instance-1');

      // F10: Verify multi-byte UTF-8 message content is safely truncated <= 8192 bytes in tool results
      const hugeChinese = '中文测试内容'.repeat(600); // ~10,800 UTF-8 bytes
      await pool.query(
        `INSERT INTO messages (group_id, msg_id, sender_platform_user_id, is_own, text, sent_at, delivery_status)
         VALUES ($1, 'huge-1', 'ext-1', FALSE, $2, NOW(), 'sent')`,
        [groupId, hugeChinese],
      );
      // Also insert a failed own message that must be excluded from get_recent_messages
      await pool.query(
        `INSERT INTO messages (group_id, client_msg_id, sender_account_id, sender_platform_user_id, is_own, text, sent_at, delivery_status)
         VALUES ($1, 'failed-1', 'acc-1', 'plat_acc-1', TRUE, 'SHOULD_NOT_APPEAR', NOW(), 'failed')`,
        [groupId],
      );

      // Script mock-agent to call get_recent_messages and then finish
      mockAgent.setDefaultTurnScript([
        {
          kind: 'tool_use',
          id: 'tc-1',
          name: 'get_recent_messages',
          input: { limit: 10 },
        },
        { kind: 'end_turn', text: 'done' },
      ]);
      // Expire lease so our instance can run it
      await pool.query(`UPDATE agent_runs SET lease_until = NOW() - INTERVAL '1 second' WHERE id = $1`, [runId]);
      await app.agentService.resumeRunningRuns();
      await waitFor(async () => {
        const r = await pool.query<{ status: string }>('SELECT status FROM agent_runs WHERE id = $1', [runId]);
        return r.rows[0]?.status === 'finished' ? true : false;
      });

      const runRow = await pool.query<{
        messages_history: Array<{
          role: string;
          content: Array<{ type: string; content?: string }>;
        }>;
      }>('SELECT messages_history FROM agent_runs WHERE id = $1', [runId]);
      const toolResultBlock = runRow.rows[0]?.messages_history
        .flatMap((m) => m.content)
        .find((b) => b.type === 'tool_result');
      expect(toolResultBlock?.content).toBeTruthy();
      expect(Buffer.byteLength(toolResultBlock!.content!, 'utf8')).toBeLessThanOrEqual(8192);
      expect(toolResultBlock!.content!).not.toContain('SHOULD_NOT_APPEAR');
    } finally {
      await app.close();
    }
  });

  it('F6: transport/socket error maps to 504 NETWORK_TIMEOUT (unknown outcome, never blind re-queue)', async () => {
    // Point GatewayClient at an unreachable local port
    const deadClient = new GatewayClient('http://127.0.0.1:1');
    let caught: unknown = null;
    try {
      await deadClient.sendMessage('gw-1', 'acc-1', 'hello', 'c-f6');
    } catch (err) {
      caught = err;
    }
    expect(caught).toBeInstanceOf(GatewayError);
    expect((caught as GatewayError).status).toBe(504);
    expect((caught as GatewayError).code).toBe('NETWORK_TIMEOUT');
  });

  it('F7: microsecond-separated same-millisecond messages paginate with zero skips', async () => {
    const config = loadConfig({ DATABASE_URL: testDbUrl, GATEWAY_URL: gatewayUrl, AGENT_URL: agentUrl });
    const app = await buildApp({ config, pool, startBackgroundWorkers: false });
    try {
      const { accessToken } = await loginAdmin(app);
      const groupId = randomUUID();
      await pool.query(
        `INSERT INTO groups (id, gateway_group_id, status, creator_account_id)
         VALUES ($1, 'gw-f7', 'active', 'acc-1')`,
        [groupId],
      );

      // Insert 3 messages within the EXACT same millisecond, differing only in microseconds
      await pool.query(
        `INSERT INTO messages (group_id, msg_id, sender_platform_user_id, is_own, text, sent_at, delivery_status) VALUES
         ($1, 'm-1', 'u1', FALSE, 't1', '2026-12-02T10:00:00.123100Z'::timestamptz, 'sent'),
         ($1, 'm-2', 'u1', FALSE, 't2', '2026-12-02T10:00:00.123500Z'::timestamptz, 'sent'),
         ($1, 'm-3', 'u1', FALSE, 't3', '2026-12-02T10:00:00.123900Z'::timestamptz, 'sent')`,
        [groupId],
      );

      const collected: string[] = [];
      let cursor: string | null = null;
      for (let i = 0; i < 4; i++) {
        const url: string = cursor
          ? `/api/groups/${groupId}/messages?limit=1&before=${encodeURIComponent(cursor)}`
          : `/api/groups/${groupId}/messages?limit=1`;
        const res = await app.inject({
          method: 'GET',
          url,
          headers: { authorization: `Bearer ${accessToken}` },
        });
        expect(res.statusCode).toBe(200);
        const page = res.json() as { items: Array<{ msgId: string }>; nextCursor: string | null };
        for (const item of page.items) collected.push(item.msgId);
        cursor = page.nextCursor;
        if (!cursor) break;
      }

      expect(collected).toEqual(['m-3', 'm-2', 'm-1']);
    } finally {
      await app.close();
    }
  });

  it('F8: concurrent transition CAS loser never calls gateway disconnect; transition->online connects gateway', async () => {
    const config = loadConfig({ DATABASE_URL: testDbUrl, GATEWAY_URL: gatewayUrl, AGENT_URL: agentUrl });
    const app = await buildApp({ config, pool, startBackgroundWorkers: false });
    try {
      const { accessToken } = await loginAdmin(app);
      // Transition idle -> online via /transition must call gateway.connectAccount and persist platformUserId
      const tOnline = await app.inject({
        method: 'POST',
        url: '/api/accounts/acc-1/transition',
        headers: { authorization: `Bearer ${accessToken}` },
        payload: { to: 'online', expectedFrom: 'idle' },
      });
      expect(tOnline.statusCode).toBe(200);
      const accAfterOnline = await pool.query<{ platform_user_id: string | null }>(
        'SELECT platform_user_id FROM accounts WHERE id = $1',
        ['acc-1'],
      );
      expect(accAfterOnline.rows[0]?.platform_user_id).toBe('plat_acc-1');

      // Spy on gateway.disconnectAccount and fire 5 concurrent online -> disconnected transitions
      const disconnectSpy = vi.spyOn(app.gatewayClient, 'disconnectAccount');
      const results = await Promise.all(
        Array.from({ length: 5 }, () =>
          app.inject({
            method: 'POST',
            url: '/api/accounts/acc-1/transition',
            headers: { authorization: `Bearer ${accessToken}` },
            payload: { to: 'disconnected', expectedFrom: 'online' },
          }),
        ),
      );
      const successes = results.filter((r) => r.statusCode === 200);
      const conflicts = results.filter((r) => r.statusCode === 409);
      expect(successes).toHaveLength(1);
      expect(conflicts).toHaveLength(4);
      // Only the single CAS winner invoked gateway.disconnectAccount!
      expect(disconnectSpy).toHaveBeenCalledTimes(1);
    } finally {
      await app.close();
    }
  });

  it('F9 & F12: seq=0 ephemeral alerts never poison monotonic WS seqs, and logout immediately closes WS with 4001', async () => {
    const config = loadConfig({ DATABASE_URL: testDbUrl, GATEWAY_URL: gatewayUrl, AGENT_URL: agentUrl });
    const app = await buildApp({ config, pool, startBackgroundWorkers: false });
    await app.listen({ port: 0, host: '127.0.0.1' });
    const port = (app.server.address() as AddressInfo).port;
    try {
      const { accessToken } = await loginAdmin(app);
      const ws = new WebSocket(`ws://127.0.0.1:${port}/ws`);
      const received: Array<{ seq?: number; type: string }> = [];

      await new Promise<void>((resolve, reject) => {
        ws.on('open', () => {
          ws.send(JSON.stringify({ type: 'auth', accessToken }));
        });
        ws.on('message', (raw) => {
          const msg = JSON.parse(raw.toString('utf8')) as { seq?: number; type: string; success?: boolean };
          if (msg.type === 'auth' && msg.success) {
            resolve();
            return;
          }
          received.push(msg);
        });
        ws.on('error', reject);
      });

      // F9: Ephemeral seq=0 alert delivers immediately and never blocks subsequent monotonic persistent events
      await app.eventBus.recordAndPublish(pool, 'message', { text: 'first' });
      app.eventBus.publish({ seq: 0, type: 'inconsistency', payload: { kind: 'db_down' } });
      await app.eventBus.recordAndPublish(pool, 'message', { text: 'second' });

      await waitFor(async () => (received.length >= 3 ? true : false));
      const persistentSeqs = received.filter((r) => (r.seq ?? 0) > 0).map((r) => r.seq!);
      expect(received.some((r) => r.seq === 0 && r.type === 'inconsistency')).toBe(true);
      expect(persistentSeqs).toHaveLength(2);
      expect(persistentSeqs[1]).toBeGreaterThan(persistentSeqs[0]);

      // F12: Logging out immediately closes the already-authenticated WS with code 4001
      const closePromise = new Promise<number>((resolve) => {
        ws.on('close', (code) => resolve(code));
      });
      const logoutRes = await app.inject({
        method: 'POST',
        url: '/api/auth/logout',
        headers: { authorization: `Bearer ${accessToken}` },
      });
      expect(logoutRes.statusCode).toBe(200);

      const closeCode = await closePromise;
      expect(closeCode).toBe(4001);
    } finally {
      await app.close();
    }
  });

  it('F11: concurrent leave-all returns 409 & gateway 503 during reconcile fails job without marking left', async () => {
    const config = loadConfig({ DATABASE_URL: testDbUrl, GATEWAY_URL: gatewayUrl, AGENT_URL: agentUrl });
    const app = await buildApp({ config, pool, startBackgroundWorkers: false });
    try {
      const { accessToken } = await loginAdmin(app);
      await app.inject({
        method: 'POST',
        url: '/api/accounts/acc-1/connect',
        headers: { authorization: `Bearer ${accessToken}` },
      });
      const gwGroup = await app.gatewayClient.createGroup('acc-1');
      const groupId = randomUUID();
      await pool.query(
        `INSERT INTO groups (id, gateway_group_id, status, creator_account_id)
         VALUES ($1, $2, 'active', 'acc-1')`,
        [groupId, gwGroup.groupId],
      );
      await pool.query(
        `INSERT INTO group_members (group_id, platform_user_id, account_id, role)
         VALUES ($1, 'plat_acc-1', 'acc-1', 'creator')`,
        [groupId],
      );

      // Inject a 503 outage on gateway member reconciliation so leave-all cannot verify gateway state
      vi.spyOn(app.gatewayClient, 'getGroupMembers').mockRejectedValueOnce(
        new GatewayError(503, 'SERVICE_UNAVAILABLE', 'Gateway unavailable'),
      );

      const first = await app.inject({
        method: 'POST',
        url: `/api/groups/${groupId}/leave-all`,
        headers: { authorization: `Bearer ${accessToken}` },
      });
      expect(first.statusCode).toBe(202);
      const { jobId } = first.json() as { jobId: string };

      const finishedFirst = await waitFor(async () => {
        const j = await app.groupService.getJob(jobId);
        return j.status !== 'running' ? j : false;
      });
      expect(finishedFirst.status).toBe('failed');

      // Group must NOT be falsely marked 'left'
      const gRow = await pool.query<{ status: string }>('SELECT status FROM groups WHERE id = $1', [groupId]);
      expect(gRow.rows[0]?.status).toBe('active');

      // Verify concurrent mutual exclusion via DB unique index
      await pool.query(
        `INSERT INTO jobs (id, type, status, group_id, state) VALUES ($1, 'leave_all', 'running', $2, '{}'::jsonb)`,
        [randomUUID(), groupId],
      );
      const concurrent = await app.inject({
        method: 'POST',
        url: `/api/groups/${groupId}/leave-all`,
        headers: { authorization: `Bearer ${accessToken}` },
      });
      expect(concurrent.statusCode).toBe(409);
      expect(concurrent.json().error.code).toBe('LEAVE_ALREADY_RUNNING');
    } finally {
      await app.close();
    }
  });

  it('F15 & F18: backdated 2024 trigger message is preserved in get_recent_messages(limit=3) & tool schemas disallow additionalProperties', async () => {
    // F18: Every declared tool schema matches strict runtime validation with additionalProperties: false
    for (const tool of AGENT_TOOLS) {
      expect(tool.input_schema.additionalProperties).toBe(false);
    }

    const config = loadConfig({ DATABASE_URL: testDbUrl, GATEWAY_URL: gatewayUrl, AGENT_URL: agentUrl });
    const app = await buildApp({ config, pool, startBackgroundWorkers: false });
    try {
      const groupId = randomUUID();
      await pool.query(
        `INSERT INTO groups (id, gateway_group_id, status, creator_account_id, agent_enabled)
         VALUES ($1, 'gw-f15', 'active', 'acc-1', TRUE)`,
        [groupId],
      );
      // Insert 4 newer 2026 messages and 1 backdated 2024 trigger message
      await pool.query(
        `INSERT INTO messages (group_id, msg_id, sender_platform_user_id, is_own, text, sent_at, delivery_status) VALUES
         ($1, 'newer-1', 'ext-1', FALSE, 'n1', '2026-12-01T10:00:01Z'::timestamptz, 'sent'),
         ($1, 'newer-2', 'ext-1', FALSE, 'n2', '2026-12-01T10:00:02Z'::timestamptz, 'sent'),
         ($1, 'newer-3', 'ext-1', FALSE, 'n3', '2026-12-01T10:00:03Z'::timestamptz, 'sent'),
         ($1, 'newer-4', 'ext-1', FALSE, 'n4', '2026-12-01T10:00:04Z'::timestamptz, 'sent'),
         ($1, 'old-2024', 'ext-1', FALSE, 'backdated trigger', '2024-01-01T00:00:00Z'::timestamptz, 'sent')`,
        [groupId],
      );

      mockAgent.setDefaultTurnScript([
        { kind: 'tool_use', id: 'tc-f15', name: 'get_recent_messages', input: { limit: 3 } },
        { kind: 'end_turn', text: 'ok' },
      ]);

      const runId = randomUUID();
      const initialHistory = [
        {
          role: 'user',
          content: [
            {
              type: 'text',
              text: JSON.stringify({
                groupId,
                triggerMessages: [
                  {
                    msgId: 'old-2024',
                    senderPlatformUserId: 'ext-1',
                    text: 'backdated trigger',
                    sentAt: '2024-01-01T00:00:00.000Z',
                  },
                ],
                policy: { autoKickEnabled: false },
                ownPlatformUserIds: [],
              }),
            },
          ],
        },
      ];
      await pool.query(
        `INSERT INTO agent_runs (id, group_id, status, messages_history)
         VALUES ($1, $2, 'running', $3::jsonb)`,
        [runId, groupId, JSON.stringify(initialHistory)],
      );

      await app.agentService.resumeRunningRuns();
      await waitFor(async () => {
        const r = await pool.query<{ status: string }>('SELECT status FROM agent_runs WHERE id = $1', [runId]);
        return r.rows[0]?.status === 'finished' ? true : false;
      });

      const runRow = await pool.query<{
        messages_history: Array<{ role: string; content: Array<{ type: string; content?: string }> }>;
      }>('SELECT messages_history FROM agent_runs WHERE id = $1', [runId]);
      const toolResultBlock = runRow.rows[0]?.messages_history
        .flatMap((m) => m.content)
        .find((b) => b.type === 'tool_result');
      const parsed = JSON.parse(toolResultBlock!.content!) as { messages: Array<{ msgId: string }> };
      expect(parsed.messages.length).toBeLessThanOrEqual(3);
      expect(parsed.messages.some((m) => m.msgId === 'old-2024')).toBe(true);
    } finally {
      await app.close();
    }
  });

  it('Round 2 F3: immediate restart while dead-owner lease is still unexpired auto-recovers once lease expires (without second restart)', async () => {
    const config = loadConfig({ DATABASE_URL: testDbUrl, GATEWAY_URL: gatewayUrl, AGENT_URL: agentUrl });
    // Seed online accounts BEFORE starting the restarted instance
    const setupApp = await buildApp({ config, pool, startBackgroundWorkers: false });
    let adminToken = '';
    try {
      const login = await loginAdmin(setupApp);
      adminToken = login.accessToken;
      await setupApp.inject({
        method: 'POST',
        url: '/api/accounts/acc-1/connect',
        headers: { authorization: `Bearer ${adminToken}` },
      });
      await setupApp.inject({
        method: 'POST',
        url: '/api/accounts/acc-2/connect',
        headers: { authorization: `Bearer ${adminToken}` },
      });
    } finally {
      await setupApp.close();
    }

    // Seed a create_group job owned by a killed instance whose lease has NOT expired yet (expires in 1.5s)
    const jobId = randomUUID();
    await pool.query(
      `INSERT INTO jobs (id, type, status, payload, state, lease_owner, lease_until)
       VALUES ($1, 'create_group', 'running', $2::jsonb, '{}'::jsonb, 'dead-instance', NOW() + INTERVAL '1500 milliseconds')`,
      [jobId, JSON.stringify({ creatorAccountId: 'acc-1', memberAccountIds: ['acc-2'] })],
    );

    // Boot single replacement instance immediately (at boot t=0, lease is still active!)
    const restartedApp = await buildApp({ config, pool, startBackgroundWorkers: true });
    try {
      // Without restarting again, wait for lease expiry + automatic periodic lease reclamation
      const finishedJob = await waitFor(async () => {
        const j = await restartedApp.groupService.getJob(jobId);
        return j.status === 'finished' ? j : false;
      }, 6000);
      expect(finishedJob.status).toBe('finished');
      expect(finishedJob.groupId).toBeTruthy();
    } finally {
      await restartedApp.close();
    }
  });

  it('Round 2 F9: cross-instance WebSocket push delivers events written by Instance B to socket on Instance A', async () => {
    const config = loadConfig({ DATABASE_URL: testDbUrl, GATEWAY_URL: gatewayUrl, AGENT_URL: agentUrl });
    const appA = await buildApp({ config, pool, startBackgroundWorkers: false });
    const appB = await buildApp({ config, pool, startBackgroundWorkers: false });
    await appA.listen({ port: 0, host: '127.0.0.1' });
    const portA = (appA.server.address() as AddressInfo).port;

    try {
      const { accessToken } = await loginAdmin(appA);
      const wsOnA = new WebSocket(`ws://127.0.0.1:${portA}/ws`);
      const received: Array<{ seq: number; type: string; payload: Record<string, unknown> }> = [];

      await new Promise<void>((resolve, reject) => {
        wsOnA.on('open', () => {
          wsOnA.send(JSON.stringify({ type: 'auth', accessToken }));
        });
        wsOnA.on('message', (raw) => {
          const msg = JSON.parse(raw.toString('utf8')) as {
            seq?: number;
            type: string;
            success?: boolean;
            payload?: Record<string, unknown>;
          };
          if (msg.type === 'auth' && msg.success) {
            resolve();
            return;
          }
          if (typeof msg.seq === 'number') {
            received.push({ seq: msg.seq, type: msg.type, payload: msg.payload ?? {} });
          }
        });
        wsOnA.on('error', reject);
      });

      // Perform mutation on Instance B (separate in-memory EventBus!)
      const resB = await appB.inject({
        method: 'POST',
        url: '/api/accounts/acc-1/connect',
        headers: { authorization: `Bearer ${accessToken}` },
      });
      expect(resB.statusCode).toBe(200);

      // Socket connected to Instance A must receive the event within < 1.5s WITHOUT reconnecting!
      await waitFor(
        async () =>
          received.some(
            (f) => f.type === 'account_status_changed' && f.payload.accountId === 'acc-1',
          )
            ? true
            : false,
        2000,
      );
      wsOnA.close();
    } finally {
      await appB.close();
      await appA.close();
    }
  });

  it('Round 2 F7: 57 messages (56 burst + 1 backdated 2024) during WS outage replay full MessageDto with zero loss', async () => {
    const config = loadConfig({ DATABASE_URL: testDbUrl, GATEWAY_URL: gatewayUrl, AGENT_URL: agentUrl });
    const app = await buildApp({ config, pool, startBackgroundWorkers: false });
    await app.listen({ port: 0, host: '127.0.0.1' });
    const port = (app.server.address() as AddressInfo).port;

    try {
      const { accessToken } = await loginAdmin(app);
      const groupId = randomUUID();
      await pool.query(
        `INSERT INTO groups (id, gateway_group_id, status, creator_account_id)
         VALUES ($1, 'gw-r2-f7', 'active', 'acc-1')`,
        [groupId],
      );

      // Marker message before disconnect
      await app.sseConsumer.handleEventSafely({
        eventId: 1,
        type: 'message',
        data: {
          groupId: 'gw-r2-f7',
          msgId: 'marker-0',
          senderPlatformUserId: 'ext-u',
          text: 'marker before disconnect',
          sentAt: '2026-12-02T09:00:00.000Z',
        },
      });
      await publishPendingSystemEvents(pool);
      const seqRes = await pool.query<{ max_seq: string }>(
        'SELECT COALESCE(MAX(published_seq), 0) AS max_seq FROM system_events',
      );
      const markerSeq = Number(seqRes.rows[0]?.max_seq ?? 0);

      // Simulate WS disconnect while 56 recent messages + 1 backdated 2024 message arrive
      for (let i = 0; i < 56; i += 1) {
        const idx = String(i).padStart(2, '0');
        await app.sseConsumer.handleEventSafely({
          eventId: 2 + i,
          type: 'message',
          data: {
            groupId: 'gw-r2-f7',
            msgId: `burst-${idx}`,
            senderPlatformUserId: 'ext-u',
            text: `batch message ${idx}`,
            sentAt: new Date(Date.UTC(2026, 11, 2, 9, 1, i)).toISOString(),
          },
        });
      }
      await app.sseConsumer.handleEventSafely({
        eventId: 99,
        type: 'message',
        data: {
          groupId: 'gw-r2-f7',
          msgId: 'backdated-2024',
          senderPlatformUserId: 'ext-u',
          text: 'from 2024',
          sentAt: '2024-05-01T00:00:00.000Z',
        },
      });

      // Reconnect WS with sinceSeq = markerSeq
      const ws = new WebSocket(`ws://127.0.0.1:${port}/ws`);
      const replayedMsgIds: string[] = [];
      await new Promise<void>((resolve, reject) => {
        ws.on('open', () => {
          ws.send(JSON.stringify({ type: 'auth', accessToken, sinceSeq: markerSeq }));
        });
        ws.on('message', (raw) => {
          const msg = JSON.parse(raw.toString('utf8')) as {
            type: string;
            success?: boolean;
            payload?: { msgId?: string; text?: string; sentAt?: string };
          };
          if (msg.type === 'auth' && msg.success) {
            resolve();
            return;
          }
          if (msg.type === 'message' && msg.payload?.msgId && typeof msg.payload.text === 'string') {
            replayedMsgIds.push(msg.payload.msgId);
          }
        });
        ws.on('error', reject);
      });

      await waitFor(async () => (replayedMsgIds.length >= 57 ? true : false), 3000);
      expect(replayedMsgIds).toHaveLength(57);
      expect(replayedMsgIds).toContain('burst-00');
      expect(replayedMsgIds).toContain('burst-05');
      expect(replayedMsgIds).toContain('burst-55');
      expect(replayedMsgIds).toContain('backdated-2024');
      ws.close();
    } finally {
      await app.close();
    }
  });

  it('Round 2 & 3 F5: pending kick_user holds reconciliation during 503 without re-kicking or false KICK_FAILED, then records {kicked:true} once member lookup recovers', async () => {
    const config = loadConfig({ DATABASE_URL: testDbUrl, GATEWAY_URL: gatewayUrl, AGENT_URL: agentUrl });
    const app = await buildApp({ config, pool, startBackgroundWorkers: false });
    try {
      const { accessToken } = await loginAdmin(app);
      await app.inject({
        method: 'POST',
        url: '/api/accounts/acc-1/connect',
        headers: { authorization: `Bearer ${accessToken}` },
      });
      const gwGroup = await app.gatewayClient.createGroup('acc-1');
      const groupId = randomUUID();
      await pool.query(
        `INSERT INTO groups (id, gateway_group_id, status, creator_account_id, agent_enabled, auto_kick_enabled)
         VALUES ($1, $2, 'active', 'acc-1', TRUE, TRUE)`,
        [groupId, gwGroup.groupId],
      );
      await pool.query(
        `INSERT INTO group_members (group_id, platform_user_id, account_id, role)
         VALUES ($1, 'plat_acc-1', 'acc-1', 'creator')`,
        [groupId],
      );

      const runId = randomUUID();
      const pendingToolUse = {
        stepIndex: 1,
        toolUseId: 'tc-kick-1',
        name: 'kick_user',
        input: { platform_user_id: 'ext-spammer', reason: 'spam' },
        rawResponse: '{"stop_reason":"tool_use"}',
      };
      await pool.query(
        `INSERT INTO agent_runs (id, group_id, status, step_count, used_tool_use_ids, messages_history, pending_tool_use)
         VALUES ($1, $2, 'running', 1, $3::jsonb, $4::jsonb, $5::jsonb)`,
        [
          runId,
          groupId,
          JSON.stringify(['tc-kick-1']),
          JSON.stringify([
            { role: 'user', content: [{ type: 'text', text: JSON.stringify({ groupId, triggerMessages: [] }) }] },
            {
              role: 'assistant',
              content: [{ type: 'tool_use', id: 'tc-kick-1', name: 'kick_user', input: pendingToolUse.input }],
            },
          ]),
          JSON.stringify(pendingToolUse),
        ],
      );
      // Pre-existing write-ahead 'pending' kick_user intent (gateway ALREADY removed ext-spammer before crash!)
      await pool.query(
        `INSERT INTO agent_tool_executions (run_id, tool_use_id, tool_name, status, result_content, is_error, audit_verdict)
         VALUES ($1, 'tc-kick-1', 'kick_user', 'pending', '{}', FALSE, 'pass')`,
        [runId],
      );

      // Next /agent/turn (after kick_user tool_result is delivered) will end_turn
      mockAgent.setDefaultTurnScript([{ kind: 'end_turn', text: 'confirmed kicked' }]);

      // Phase 1: Member lookup temporarily returns 503 while kickMember would have been reachable
      let failMembers = true;
      const origGetMembers = app.gatewayClient.getGroupMembers.bind(app.gatewayClient);
      vi.spyOn(app.gatewayClient, 'getGroupMembers').mockImplementation(async (gid) => {
        if (failMembers) {
          throw new GatewayError(503, 'SERVICE_UNAVAILABLE', 'Member query temporarily unavailable');
        }
        return origGetMembers(gid);
      });
      const kickSpy = vi.spyOn(app.gatewayClient, 'kickMember');

      app.agentService.startLeasePoller(250);
      await app.agentService.resumeRunningRuns();
      await sleep(600);

      // While 503 is active: NO duplicate kickMember call, NO false failed step, run stays 'running'
      expect(kickSpy).toHaveBeenCalledTimes(0);
      const midRun = await app.agentService.getRun(runId);
      expect(midRun.status).toBe('running');
      expect(midRun.steps ?? []).toHaveLength(0);
      const midExec = await pool.query<{ status: string }>(
        'SELECT status FROM agent_tool_executions WHERE run_id = $1 AND tool_use_id = $2',
        [runId, 'tc-kick-1'],
      );
      expect(midExec.rows[0]?.status).toBe('pending');

      // Phase 2: Member lookup recovers -> run reconciles true { kicked: true } result & finishes!
      failMembers = false;
      const finalRun = await waitFor(async () => {
        const r = await app.agentService.getRun(runId);
        return r.status === 'finished' ? r : false;
      }, 4000);

      expect(kickSpy).toHaveBeenCalledTimes(0);
      expect(finalRun.endReason).toBe('final');
      const kickStep = finalRun.steps?.find((s) => s.name === 'kick_user');
      expect(kickStep).toBeTruthy();
      expect(kickStep?.isError).toBe(false);
      expect(kickStep?.errorCode).toBeNull();
      expect(kickStep?.resultSummary).toContain('"kicked":true');
    } finally {
      await app.close();
    }
  });

  it('Round 3 & 4 F9: late-committing transaction (>130 intervening seqs & >3.3s delay) pushes to connected WS in STRICTLY MONOTONIC seq order', async () => {
    const config = loadConfig({ DATABASE_URL: testDbUrl, GATEWAY_URL: gatewayUrl, AGENT_URL: agentUrl });
    const app = await buildApp({ config, pool, startBackgroundWorkers: false });
    await app.listen({ port: 0, host: '127.0.0.1' });
    const port = (app.server.address() as AddressInfo).port;

    const conn1 = await pool.connect();
    const conn2 = await pool.connect();
    try {
      const { accessToken } = await loginAdmin(app);
      const ws = new WebSocket(`ws://127.0.0.1:${port}/ws`);
      const received: Array<{ seq: number; payload: Record<string, unknown> }> = [];

      await new Promise<void>((resolve, reject) => {
        ws.on('open', () => {
          ws.send(JSON.stringify({ type: 'auth', accessToken }));
        });
        ws.on('message', (raw) => {
          const msg = JSON.parse(raw.toString('utf8')) as {
            seq?: number;
            type: string;
            success?: boolean;
            payload?: Record<string, unknown>;
          };
          if (msg.type === 'auth' && msg.success) {
            resolve();
            return;
          }
          if (typeof msg.seq === 'number' && msg.seq > 0) {
            received.push({ seq: msg.seq, payload: msg.payload ?? {} });
          }
        });
        ws.on('error', reject);
      });

      // 1. Open transaction on conn1, insert event with early internal seq, and hold uncommitted!
      await conn1.query('BEGIN');
      await conn1.query(
        `INSERT INTO system_events (type, payload)
         VALUES ('account_status_changed', '{"accountId":"acc-late","from":"idle","to":"online"}'::jsonb)`,
      );

      // 2. Commit 135 subsequent events on conn2 while conn1 is still open
      for (let i = 0; i < 135; i += 1) {
        await conn2.query(
          `INSERT INTO system_events (type, payload)
           VALUES ('account_status_changed', $1::jsonb)`,
          [JSON.stringify({ accountId: 'acc-fast', idx: i })],
        );
      }

      // 3. Wait until authenticated WS has received all 135 fast events
      await waitFor(
        async () => (received.some((f) => f.payload.idx === 134) ? true : false),
        3000,
      );
      expect(received.some((f) => f.payload.accountId === 'acc-late')).toBe(false);

      // 4. Delay > 3.3s, then commit conn1!
      await sleep(3350);
      await conn1.query('COMMIT');

      // 5. Connected WS must receive the late-committed event WITHOUT reconnecting...
      await waitFor(
        async () => (received.some((f) => f.payload.accountId === 'acc-late') ? true : false),
        2000,
      );
      expect(received).toHaveLength(136);

      // ...AND every single delivered frame on this socket must be STRICTLY monotonically increasing!
      for (let i = 1; i < received.length; i += 1) {
        expect(received[i].seq).toBeGreaterThan(received[i - 1].seq);
      }
      // Specifically, the late-committed event (last delivered) has a strictly higher seq than idx=134!
      expect(received[received.length - 1].payload.accountId).toBe('acc-late');
      ws.close();
    } finally {
      await conn1.query('ROLLBACK').catch(() => {});
      conn1.release();
      conn2.release();
      await app.close();
    }
  });

  it('Upgrade 9->11: historical seq gaps preserve pre-upgrade sinceSeq watermark so post-upgrade events are never skipped', async () => {
    // Simulate a schema 9 database where seq had gaps (only seq=18 and seq=20 exist, serial=20)
    await pool.query('DROP INDEX IF EXISTS idx_system_events_unpublished');
    await pool.query('DROP INDEX IF EXISTS uq_system_events_published_seq');
    await pool.query('ALTER TABLE system_events DROP COLUMN IF EXISTS published_seq');
    await pool.query('DROP SEQUENCE IF EXISTS system_events_published_seq');
    await pool.query('DROP INDEX IF EXISTS uq_sequences_name');
    await pool.query(
      'ALTER TABLE sequences DROP COLUMN IF EXISTS vars, DROP COLUMN IF EXISTS step_vars, DROP COLUMN IF EXISTS default_vars, DROP COLUMN IF EXISTS default_step_vars',
    );
    await pool.query('DROP INDEX IF EXISTS uq_jobs_type_idempotency_key');
    await pool.query('ALTER TABLE jobs DROP COLUMN IF EXISTS idempotency_key');
    await pool.query('DELETE FROM schema_migrations WHERE version >= 10');

    await pool.query('TRUNCATE TABLE system_events RESTART IDENTITY');
    await pool.query(
      `INSERT INTO system_events (seq, type, payload) VALUES
       (18, 'account_status_changed', '{"accountId":"acc-1"}'::jsonb),
       (20, 'account_status_changed', '{"accountId":"acc-2"}'::jsonb)`,
    );
    await pool.query("SELECT setval(pg_get_serial_sequence('system_events', 'seq'), 20, true)");

    // Run migrations from schema 9 -> latest (including 010 + 011)
    const migRes = await runMigrations(pool);
    expect(migRes.applied).toEqual(expect.arrayContaining([10, 11]));

    // Verify databases that previously ran 52b994c's variant of migration 14 can upgrade cleanly to 15
    await pool.query('DELETE FROM schema_migrations WHERE version >= 15');
    await pool.query('DROP INDEX IF EXISTS uq_jobs_type_idempotency_key');
    await pool.query('ALTER TABLE jobs DROP COLUMN IF EXISTS idempotency_key');
    await pool.query(
      'UPDATE schema_migrations SET checksum = $1 WHERE version = 14',
      ['1dbd7194c190c131e66303612b698468f3fdb83919161cdcc3f031a3d7ce00a3'],
    );
    const compatMigRes = await runMigrations(pool);
    expect(compatMigRes.applied).toEqual([15]);

    // Insert a brand-new event after upgrade
    await pool.query(
      `INSERT INTO system_events (type, payload)
       VALUES ('account_status_changed', '{"accountId":"acc-post-upgrade"}'::jsonb)`,
    );

    // Pre-upgrade client reconnecting with old cursor sinceSeq=20 MUST receive the new event (>= 21)!
    const config = loadConfig({ DATABASE_URL: testDbUrl, GATEWAY_URL: gatewayUrl, AGENT_URL: agentUrl });
    const app = await buildApp({ config, pool, startBackgroundWorkers: false });
    try {
      const replayed = await app.eventBus.getEventsSince(pool, 20);
      expect(replayed).toHaveLength(1);
      expect(replayed[0].seq).toBeGreaterThan(20);
      expect(replayed[0].payload.accountId).toBe('acc-post-upgrade');
    } finally {
      await app.close();
    }
  });
});
