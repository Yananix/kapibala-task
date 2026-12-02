import { randomUUID } from 'node:crypto';
import type { DeliveryStatus, WsEventFrame } from '@kapibala/shared';
import type pg from 'pg';
import type { AccountService } from '../accounts/account-service.js';
import { withTransaction } from '../db/pool.js';
import { Errors } from '../errors.js';
import { recordEvent, type EventBus } from '../events/event-bus.js';
import { GatewayClient, GatewayError } from '../gateway/client.js';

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

interface MessageRow {
  id: string;
  group_id: string;
  msg_id: string | null;
  client_msg_id: string | null;
  sender_account_id: string | null;
  sender_platform_user_id: string;
  is_own: boolean;
  text: string;
  sent_at: Date;
  sent_at_cursor?: string;
  delivery_status: DeliveryStatus | null;
  fail_code: string | null;
}

interface CursorPayload {
  sentAt: string;
  id: string;
}

function encodeCursor(sentAtExactIso: string, id: string): string {
  const payload: CursorPayload = { sentAt: sentAtExactIso, id };
  return Buffer.from(JSON.stringify(payload), 'utf8').toString('base64url');
}

function decodeCursor(cursor: string): CursorPayload {
  try {
    const raw = JSON.parse(Buffer.from(cursor, 'base64url').toString('utf8')) as Partial<CursorPayload>;
    if (
      typeof raw.sentAt !== 'string' ||
      typeof raw.id !== 'string' ||
      Number.isNaN(Date.parse(raw.sentAt))
    ) {
      throw new Error('Invalid cursor fields');
    }
    return { sentAt: raw.sentAt, id: raw.id };
  } catch {
    throw Errors.validation('Invalid pagination cursor');
  }
}

function toDto(row: MessageRow): MessageDto {
  return {
    msgId: row.msg_id,
    clientMsgId: row.client_msg_id,
    senderPlatformUserId: row.sender_platform_user_id,
    isOwn: row.is_own,
    text: row.text,
    sentAt: row.sent_at.toISOString(),
    deliveryStatus: row.is_own ? row.delivery_status : null,
    failCode: row.is_own ? row.fail_code : null,
  };
}

function buildMessageWsPayload(
  groupId: string,
  row: {
    msg_id: string | null;
    client_msg_id: string | null;
    sender_platform_user_id: string;
    is_own: boolean;
    text: string;
    sent_at: Date | string;
    delivery_status: DeliveryStatus | null;
    fail_code: string | null;
  },
): Record<string, unknown> {
  return {
    groupId,
    msgId: row.msg_id,
    clientMsgId: row.client_msg_id,
    senderPlatformUserId: row.sender_platform_user_id,
    isOwn: row.is_own,
    text: row.text,
    sentAt: typeof row.sent_at === 'string' ? row.sent_at : row.sent_at.toISOString(),
    deliveryStatus: row.is_own ? row.delivery_status : null,
    failCode: row.is_own ? row.fail_code : null,
  };
}

export interface InboundMessageResult {
  inserted: boolean;
  groupId?: string;
  msgId?: string;
  senderPlatformUserId?: string;
  text?: string;
  sentAt?: string;
  isOwn?: boolean;
  mediaUrl?: string;
  events: WsEventFrame[];
}

export class MessageService {
  private readonly pool: pg.Pool;
  private readonly gateway: GatewayClient;
  private readonly accountService: AccountService;
  private readonly eventBus: EventBus;
  private workerTimer: NodeJS.Timeout | null = null;
  private dispatching = false;
  private reconciling = false;
  private readonly timeoutConfirmMs: number;
  private readonly inFlightClientMsgIds = new Set<string>();
  private onMessageSentListeners = new Set<
    (info: { groupId: string; clientMsgId: string; msgId: string; sentAt: string }) => void
  >();

  constructor(options: {
    pool: pg.Pool;
    gateway: GatewayClient;
    accountService: AccountService;
    eventBus: EventBus;
    timeoutConfirmMs?: number;
  }) {
    this.pool = options.pool;
    this.gateway = options.gateway;
    this.accountService = options.accountService;
    this.eventBus = options.eventBus;
    this.timeoutConfirmMs = options.timeoutConfirmMs ?? 2100;
  }

  onMessageSent(
    listener: (info: { groupId: string; clientMsgId: string; msgId: string; sentAt: string }) => void,
  ): () => void {
    this.onMessageSentListeners.add(listener);
    return () => this.onMessageSentListeners.delete(listener);
  }

  notifyMessageSent(info: {
    groupId: string;
    clientMsgId: string;
    msgId: string;
    sentAt: string;
  }): void {
    for (const listener of this.onMessageSentListeners) {
      try {
        listener(info);
      } catch {
        // Isolate listener failures
      }
    }
  }

  /**
   * F4/F5/F8: Enqueues an outbound message inside a caller-supplied transaction while holding
   * FOR SHARE locks on both `accounts` and `groups` so concurrent terminal cascades strictly serialize.
   */
  async enqueueSendInTx(
    client: pg.PoolClient,
    params: {
      groupId: string;
      accountId: string;
      text: string;
      clientMsgId?: string;
    },
  ): Promise<{ clientMsgId: string; ev: WsEventFrame | null }> {
    const { groupId, accountId, text } = params;
    const clientMsgId = params.clientMsgId ?? randomUUID();

    // Recognize idempotent replay BEFORE checking current account/group status so retries succeed
    // even if the account disconnected or group state changed after the original enqueue succeeded.
    if (params.clientMsgId) {
      const existingRes = await client.query<{
        group_id: string;
        sender_account_id: string | null;
        text: string;
      }>(
        'SELECT group_id, sender_account_id, text FROM messages WHERE client_msg_id = $1',
        [clientMsgId],
      );
      const existing = existingRes.rows[0];
      if (existing) {
        if (
          existing.group_id === groupId &&
          existing.sender_account_id === accountId &&
          existing.text === text
        ) {
          return { clientMsgId, ev: null };
        }
        throw Errors.conflict(
          'IDEMPOTENCY_CONFLICT',
          `clientMsgId ${clientMsgId} was already used with a different payload`,
        );
      }
    }

    // Consistent lock order: accounts -> groups (matches AccountService & GroupService)
    const accRes = await client.query<{
      id: string;
      status: string;
      platform_user_id: string | null;
    }>('SELECT id, status, platform_user_id FROM accounts WHERE id = $1 FOR SHARE', [accountId]);
    const acc = accRes.rows[0];
    if (!acc) {
      throw Errors.notFound('ACCOUNT_NOT_FOUND', `Account ${accountId} not found`);
    }
    if (acc.status !== 'online' && acc.status !== 'rate_limited') {
      throw Errors.conflict(
        'ACCOUNT_UNAVAILABLE',
        `Account ${accountId} is unavailable (status: ${acc.status})`,
      );
    }

    const groupRes = await client.query<{ id: string; status: string }>(
      'SELECT id, status FROM groups WHERE id = $1 FOR SHARE',
      [groupId],
    );
    const group = groupRes.rows[0];
    if (!group) {
      throw Errors.notFound('GROUP_NOT_FOUND', `Group ${groupId} not found`);
    }
    if (group.status !== 'active') {
      throw Errors.conflict('GROUP_UNREACHABLE', `Group ${groupId} is ${group.status}`);
    }

    const memberRes = await client.query<{ platform_user_id: string }>(
      'SELECT platform_user_id FROM group_members WHERE group_id = $1 AND account_id = $2',
      [groupId, accountId],
    );
    const member = memberRes.rows[0];
    if (!member) {
      throw Errors.conflict(
        'ACCOUNT_NOT_IN_GROUP',
        `Account ${accountId} is not a member of group ${groupId}`,
      );
    }

    const senderPlatformUserId = acc.platform_user_id ?? member.platform_user_id;
    const ins = await client.query<{ sent_at: Date }>(
      `INSERT INTO messages (
         group_id, client_msg_id, sender_account_id, sender_platform_user_id,
         is_own, text, sent_at, delivery_status
       )
       VALUES ($1, $2, $3, $4, TRUE, $5, NOW(), 'queued')
       ON CONFLICT (client_msg_id) DO NOTHING
       RETURNING sent_at`,
      [groupId, clientMsgId, accountId, senderPlatformUserId, text],
    );

    if (ins.rowCount === 0) {
      const existingRes = await client.query<{
        group_id: string;
        sender_account_id: string | null;
        text: string;
      }>(
        'SELECT group_id, sender_account_id, text FROM messages WHERE client_msg_id = $1',
        [clientMsgId],
      );
      const existing = existingRes.rows[0];
      if (
        existing &&
        existing.group_id === groupId &&
        existing.sender_account_id === accountId &&
        existing.text === text
      ) {
        return { clientMsgId, ev: null };
      }
      throw Errors.conflict(
        'IDEMPOTENCY_CONFLICT',
        `clientMsgId ${clientMsgId} was already used with a different payload`,
      );
    }

    const ev = await recordEvent(
      client,
      'message',
      buildMessageWsPayload(groupId, {
        msg_id: null,
        client_msg_id: clientMsgId,
        sender_platform_user_id: senderPlatformUserId,
        is_own: true,
        text,
        sent_at: ins.rows[0].sent_at,
        delivery_status: 'queued',
        fail_code: null,
      }),
    );

    return { clientMsgId, ev };
  }

  async enqueueSend(params: {
    groupId: string;
    accountId: string;
    text: string;
    clientMsgId?: string;
  }): Promise<{ clientMsgId: string }> {
    const result = await withTransaction(this.pool, (client) => this.enqueueSendInTx(client, params));
    if (result.ev) {
      this.eventBus.publish(result.ev);
    }
    void this.processOutboundQueue().catch(() => {});
    return { clientMsgId: result.clientMsgId };
  }

  triggerDispatch(): void {
    void this.processOutboundQueue().catch(() => {});
  }

  async getMessageByClientMsgId(clientMsgId: string): Promise<MessageDto | null> {
    const res = await this.pool.query<MessageRow>(
      `SELECT id, group_id, msg_id, client_msg_id, sender_account_id, sender_platform_user_id,
              is_own, text, sent_at, delivery_status, fail_code
       FROM messages
       WHERE client_msg_id = $1`,
      [clientMsgId],
    );
    return res.rows[0] ? toDto(res.rows[0]) : null;
  }

  async listMessages(params: {
    groupId: string;
    before?: string;
    limit?: number;
  }): Promise<MessagesPageDto> {
    const limit = Math.min(Math.max(params.limit ?? 50, 1), 100);
    const cursor = params.before ? decodeCursor(params.before) : null;

    const groupExists = await this.pool.query('SELECT 1 FROM groups WHERE id = $1', [params.groupId]);
    if (groupExists.rowCount === 0) {
      throw Errors.notFound('GROUP_NOT_FOUND', `Group ${params.groupId} not found`);
    }

    // F7: Preserve full PostgreSQL microsecond precision in cursor to prevent same-ms skips
    const selectCols = `
      id, group_id, msg_id, client_msg_id, sender_account_id, sender_platform_user_id,
      is_own, text, sent_at,
      to_char(sent_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS sent_at_cursor,
      delivery_status, fail_code
    `;

    const res = cursor
      ? await this.pool.query<MessageRow>(
          `SELECT ${selectCols}
           FROM messages
           WHERE group_id = $1
             AND (sent_at < $2::timestamptz OR (sent_at = $2::timestamptz AND id < $3::bigint))
           ORDER BY sent_at DESC, id DESC
           LIMIT $4`,
          [params.groupId, cursor.sentAt, cursor.id, limit + 1],
        )
      : await this.pool.query<MessageRow>(
          `SELECT ${selectCols}
           FROM messages
           WHERE group_id = $1
           ORDER BY sent_at DESC, id DESC
           LIMIT $2`,
          [params.groupId, limit + 1],
        );

    const hasMore = res.rows.length > limit;
    const pageRows = hasMore ? res.rows.slice(0, limit) : res.rows;
    const lastRow = pageRows[pageRows.length - 1];
    const nextCursor =
      hasMore && lastRow
        ? encodeCursor(lastRow.sent_at_cursor ?? lastRow.sent_at.toISOString(), lastRow.id)
        : null;

    return {
      items: pageRows.map(toDto),
      nextCursor,
    };
  }

  async markGroupUnreachableInTx(client: pg.PoolClient, groupId: string): Promise<WsEventFrame[]> {
    const emitted: WsEventFrame[] = [];
    await client.query(
      `UPDATE groups SET status = 'unreachable', updated_at = NOW() WHERE id = $1 AND status = 'active'`,
      [groupId],
    );

    const stoppedRuns = await client.query<{ id: string; current_step_index: number }>(
      `UPDATE sequence_runs
       SET status = 'stopped', updated_at = NOW()
       WHERE group_id = $1 AND status = 'running'
       RETURNING id, current_step_index`,
      [groupId],
    );
    for (const run of stoppedRuns.rows) {
      const ev = await recordEvent(client, 'sequence_run', {
        runId: run.id,
        groupId,
        status: 'stopped',
        currentStepIndex: run.current_step_index,
      });
      emitted.push(ev);
    }

    const cancelledMsgs = await client.query<{ client_msg_id: string | null }>(
      `UPDATE messages
       SET delivery_status = 'cancelled', fail_code = 'GROUP_UNREACHABLE', updated_at = NOW()
       WHERE group_id = $1 AND delivery_status = 'queued' AND dispatch_started_at IS NULL
       RETURNING client_msg_id`,
      [groupId],
    );
    for (const row of cancelledMsgs.rows) {
      emitted.push(
        await recordEvent(client, 'message', {
          groupId,
          msgId: null,
          clientMsgId: row.client_msg_id,
          isOwn: true,
          deliveryStatus: 'cancelled',
        }),
      );
    }

    return emitted;
  }

  async markGroupUnreachable(groupId: string): Promise<void> {
    const events = await withTransaction(this.pool, (client) =>
      this.markGroupUnreachableInTx(client, groupId),
    );
    if (events.length > 0) {
      this.eventBus.publish(events);
    }
  }

  async processOutboundQueue(): Promise<void> {
    if (this.dispatching) return;
    this.dispatching = true;
    try {
      const candidates = await this.pool.query<{
        id: string;
        group_id: string;
        gateway_group_id: string;
        client_msg_id: string;
        sender_account_id: string;
        text: string;
      }>(
        `SELECT DISTINCT ON (m.sender_account_id)
           m.id,
           m.group_id,
           g.gateway_group_id,
           m.client_msg_id,
           m.sender_account_id,
           m.text
         FROM messages m
         JOIN accounts a ON a.id = m.sender_account_id
         JOIN groups g ON g.id = m.group_id
         WHERE m.delivery_status = 'queued'
           AND m.dispatch_started_at IS NULL
           AND a.status = 'online'
           AND g.status = 'active'
           AND NOT EXISTS (
             SELECT 1 FROM messages older
             WHERE older.sender_account_id = m.sender_account_id
               AND (
                 older.delivery_status = 'unknown'
                 OR (older.delivery_status = 'queued' AND older.dispatch_started_at IS NOT NULL)
               )
           )
         ORDER BY m.sender_account_id, m.id ASC`,
      );

      await Promise.all(candidates.rows.map((row) => this.dispatchOne(row)));
    } finally {
      this.dispatching = false;
    }
  }

  private async emitStatusUpdate(
    groupId: string,
    clientMsgId: string,
    deliveryStatus: DeliveryStatus,
    msgId: string | null = null,
  ): Promise<void> {
    const cur = await this.pool.query<MessageRow>(
      `SELECT id, group_id, msg_id, client_msg_id, sender_account_id, sender_platform_user_id,
              is_own, text, sent_at, delivery_status, fail_code
       FROM messages
       WHERE client_msg_id = $1`,
      [clientMsgId],
    );
    const row = cur.rows[0];
    const payload = row
      ? buildMessageWsPayload(groupId, row)
      : {
          groupId,
          msgId,
          clientMsgId,
          isOwn: true,
          deliveryStatus,
        };
    await this.eventBus.recordAndPublish(this.pool, 'message', payload);
  }

  private async dispatchOne(row: {
    id: string;
    group_id: string;
    gateway_group_id: string;
    client_msg_id: string;
    sender_account_id: string;
    text: string;
  }): Promise<void> {
    // Commit dispatch_started_at BEFORE sending HTTP request to gateway so a crash mid-request
    // never blindly duplicates the message on restart.
    const claimed = await this.pool.query<{ id: string }>(
      `UPDATE messages
       SET dispatch_started_at = NOW(), updated_at = NOW()
       WHERE id = $1 AND delivery_status = 'queued' AND dispatch_started_at IS NULL
       RETURNING id`,
      [row.id],
    );
    if (claimed.rowCount === 0) {
      return;
    }

    this.inFlightClientMsgIds.add(row.client_msg_id);
    try {
      await this.gateway.sendMessage(row.gateway_group_id, {
        accountId: row.sender_account_id,
        clientMsgId: row.client_msg_id,
        text: row.text,
      });

      const upd = await this.pool.query(
        `UPDATE messages
         SET delivery_status = 'accepted', updated_at = NOW()
         WHERE id = $1 AND delivery_status = 'queued'`,
        [row.id],
      );
      if (upd.rowCount && upd.rowCount > 0) {
        await this.emitStatusUpdate(row.group_id, row.client_msg_id, 'accepted');
      }
    } catch (err) {
      if (!(err instanceof GatewayError)) {
        const upd = await this.pool.query(
          `UPDATE messages
           SET delivery_status = 'unknown',
               timeout_at = COALESCE(timeout_at, NOW()),
               first_timeout_at = COALESCE(first_timeout_at, NOW()),
               updated_at = NOW()
           WHERE id = $1 AND delivery_status = 'queued'`,
          [row.id],
        );
        if (upd.rowCount && upd.rowCount > 0) {
          await this.emitStatusUpdate(row.group_id, row.client_msg_id, 'unknown');
        }
        return;
      }

      switch (err.code) {
        case 'RATE_LIMITED': {
          await this.accountService.markRateLimited(
            row.sender_account_id,
            err.retryAfterSeconds ?? 5,
          );
          await this.pool.query(
            `UPDATE messages
             SET dispatch_started_at = NULL, updated_at = NOW()
             WHERE id = $1 AND delivery_status = 'queued'`,
            [row.id],
          );
          break;
        }
        case 'ACCOUNT_SUSPENDED': {
          await this.accountService.markTerminalFromExternal(row.sender_account_id, 'suspended');
          break;
        }
        case 'SESSION_EXPIRED': {
          await this.accountService.markTerminalFromExternal(row.sender_account_id, 'session_expired');
          break;
        }
        case 'GROUP_WRITE_FORBIDDEN': {
          const upd = await this.pool.query(
            `UPDATE messages
             SET delivery_status = 'failed', fail_code = 'GROUP_WRITE_FORBIDDEN', updated_at = NOW()
             WHERE id = $1 AND delivery_status IN ('queued', 'accepted', 'unknown')`,
            [row.id],
          );
          if (upd.rowCount && upd.rowCount > 0) {
            await this.emitStatusUpdate(row.group_id, row.client_msg_id, 'failed');
          }
          await this.markGroupUnreachable(row.group_id);
          break;
        }
        case 'SENDER_NOT_IN_GROUP':
        case 'ACCOUNT_OFFLINE': {
          const upd = await this.pool.query(
            `UPDATE messages
             SET delivery_status = 'failed', fail_code = $2, updated_at = NOW()
             WHERE id = $1 AND delivery_status IN ('queued', 'accepted', 'unknown')`,
            [row.id, err.code],
          );
          if (upd.rowCount && upd.rowCount > 0) {
            await this.emitStatusUpdate(row.group_id, row.client_msg_id, 'failed');
          }
          break;
        }
        case 'NETWORK_TIMEOUT': {
          const upd = await this.pool.query(
            `UPDATE messages
             SET delivery_status = 'unknown',
                 timeout_at = COALESCE(timeout_at, NOW()),
                 first_timeout_at = COALESCE(first_timeout_at, NOW()),
                 updated_at = NOW()
             WHERE id = $1 AND delivery_status = 'queued'`,
            [row.id],
          );
          if (upd.rowCount && upd.rowCount > 0) {
            await this.emitStatusUpdate(row.group_id, row.client_msg_id, 'unknown');
          }
          break;
        }
        case 'SERVICE_UNAVAILABLE': {
          // Explicit HTTP 503 from gateway: rejected before processing, safe to keep queued
          await this.pool.query(
            `UPDATE messages
             SET dispatch_started_at = NULL, updated_at = NOW()
             WHERE id = $1 AND delivery_status = 'queued'`,
            [row.id],
          );
          break;
        }
        default: {
          const upd = await this.pool.query(
            `UPDATE messages
             SET delivery_status = 'failed', fail_code = $2, updated_at = NOW()
             WHERE id = $1 AND delivery_status IN ('queued', 'accepted', 'unknown')`,
            [row.id, err.code],
          );
          if (upd.rowCount && upd.rowCount > 0) {
            await this.emitStatusUpdate(row.group_id, row.client_msg_id, 'failed');
          }
        }
      }
    } finally {
      this.inFlightClientMsgIds.delete(row.client_msg_id);
    }
  }

  async reconcileUnknownMessages(): Promise<void> {
    if (this.reconciling) return;
    this.reconciling = true;
    try {
      // F6: Only promote orphaned mid-flight rows older than 5s (> 3s HTTP send timeout)
      // and never touch clientMsgIds currently active in this process.
      const inFlightList = Array.from(this.inFlightClientMsgIds);
      if (inFlightList.length > 0) {
        await this.pool.query(
          `UPDATE messages
           SET delivery_status = 'unknown',
               timeout_at = COALESCE(timeout_at, dispatch_started_at, NOW()),
               first_timeout_at = COALESCE(first_timeout_at, dispatch_started_at, NOW()),
               updated_at = NOW()
           WHERE delivery_status = 'queued'
             AND dispatch_started_at IS NOT NULL
             AND dispatch_started_at < NOW() - INTERVAL '5 seconds'
             AND NOT (client_msg_id = ANY($1::text[]))`,
          [inFlightList],
        );
      } else {
        await this.pool.query(
          `UPDATE messages
           SET delivery_status = 'unknown',
               timeout_at = COALESCE(timeout_at, dispatch_started_at, NOW()),
               first_timeout_at = COALESCE(first_timeout_at, dispatch_started_at, NOW()),
               updated_at = NOW()
           WHERE delivery_status = 'queued'
             AND dispatch_started_at IS NOT NULL
             AND dispatch_started_at < NOW() - INTERVAL '5 seconds'`,
        );
      }

      const unknownRows = await this.pool.query<{
        id: string;
        group_id: string;
        gateway_group_id: string;
        client_msg_id: string;
        retry_count: number;
        elapsed_ms: number;
      }>(
        `SELECT m.id, m.group_id, g.gateway_group_id, m.client_msg_id, m.retry_count,
                (EXTRACT(EPOCH FROM (NOW() - COALESCE(m.timeout_at, m.updated_at))) * 1000)::double precision AS elapsed_ms
         FROM messages m
         JOIN groups g ON g.id = m.group_id
         WHERE m.delivery_status = 'unknown'`,
      );

      // F6: Reconcile unknown messages concurrently so one slow query cannot block others
      await Promise.all(
        unknownRows.rows.map(async (row) => {
          try {
            const found = await this.gateway.getMessageByClientId(
              row.gateway_group_id,
              row.client_msg_id,
            );
            if (found) {
              await this.handleMessageSentEvent({
                clientMsgId: row.client_msg_id,
                msgId: found.msgId,
                sentAt: found.sentAt,
              });
              return;
            }

            // Confirmed 404: only act once > timeoutConfirmMs (2.1s) after timeout_at
            if (row.elapsed_ms < this.timeoutConfirmMs) {
              return;
            }

            if (row.retry_count < 1) {
              await this.pool.query(
                `UPDATE messages
                 SET delivery_status = 'queued',
                     retry_count = retry_count + 1,
                     dispatch_started_at = NULL,
                     timeout_at = NULL,
                     updated_at = NOW()
                 WHERE id = $1 AND delivery_status = 'unknown'`,
                [row.id],
              );
            } else {
              const upd = await this.pool.query(
                `UPDATE messages
                 SET delivery_status = 'failed',
                     fail_code = 'NETWORK_TIMEOUT',
                     timeout_at = NULL,
                     updated_at = NOW()
                 WHERE id = $1 AND delivery_status = 'unknown'`,
                [row.id],
              );
              if (upd.rowCount && upd.rowCount > 0) {
                await this.emitStatusUpdate(row.group_id, row.client_msg_id, 'failed');
              }
            }
          } catch (err) {
            if (err instanceof GatewayError && err.status === 503) {
              // Stay unknown while by-client-id is unavailable; resolve on recovery
              return;
            }
          }
        }),
      );
    } finally {
      this.reconciling = false;
    }
  }

  async handleMessageSentEventInTx(
    client: pg.PoolClient,
    params: { clientMsgId: string; msgId: string; sentAt: string },
  ): Promise<{ groupId: string; ev: WsEventFrame } | null> {
    const { clientMsgId, msgId, sentAt } = params;
    const res = await client.query<{ id: string; group_id: string }>(
      `SELECT id, group_id FROM messages WHERE client_msg_id = $1 FOR UPDATE`,
      [clientMsgId],
    );
    const row = res.rows[0];
    if (!row) {
      return null;
    }

    // F1: Merge & delete any standalone echo row with the same (group_id, msg_id), preserving media_url
    const echoRes = await client.query<{ media_url: string | null }>(
      `DELETE FROM messages
       WHERE group_id = $1 AND msg_id = $2 AND id <> $3
       RETURNING media_url`,
      [row.group_id, msgId, row.id],
    );
    const echoMediaUrl = echoRes.rows[0]?.media_url ?? null;

    const updSent = await client.query<{
      msg_id: string | null;
      client_msg_id: string | null;
      sender_platform_user_id: string;
      is_own: boolean;
      text: string;
      sent_at: Date;
      delivery_status: DeliveryStatus | null;
      fail_code: string | null;
    }>(
      `UPDATE messages
       SET msg_id = $2,
           sent_at = $3::timestamptz,
           delivery_status = 'sent',
           fail_code = NULL,
           timeout_at = NULL,
           first_timeout_at = NULL,
           media_url = COALESCE(media_url, $4),
           updated_at = NOW()
       WHERE id = $1
       RETURNING msg_id, client_msg_id, sender_platform_user_id, is_own, text, sent_at, delivery_status, fail_code`,
      [row.id, msgId, sentAt, echoMediaUrl],
    );

    const ev = await recordEvent(
      client,
      'message',
      buildMessageWsPayload(row.group_id, updSent.rows[0]),
    );
    return { groupId: row.group_id, ev };
  }

  async handleMessageSentEvent(params: {
    clientMsgId: string;
    msgId: string;
    sentAt: string;
  }): Promise<void> {
    const outcome = await withTransaction(this.pool, (client) =>
      this.handleMessageSentEventInTx(client, params),
    );
    if (outcome) {
      this.eventBus.publish(outcome.ev);
      for (const listener of this.onMessageSentListeners) {
        try {
          listener({
            groupId: outcome.groupId,
            clientMsgId: params.clientMsgId,
            msgId: params.msgId,
            sentAt: params.sentAt,
          });
        } catch {
          // Isolate listener errors
        }
      }
    }
  }

  async handleMessageFailedEventInTx(
    client: pg.PoolClient,
    params: { clientMsgId: string; code: string },
  ): Promise<{ groupId: string; senderAccountId: string | null; events: WsEventFrame[] } | null> {
    const { clientMsgId, code } = params;
    const res = await client.query<{
      id: string;
      group_id: string;
      sender_account_id: string | null;
      msg_id: string | null;
      client_msg_id: string | null;
      sender_platform_user_id: string;
      is_own: boolean;
      text: string;
      sent_at: Date;
      delivery_status: DeliveryStatus | null;
      fail_code: string | null;
    }>(
      `UPDATE messages
       SET delivery_status = 'failed', fail_code = $2, timeout_at = NULL, updated_at = NOW()
       WHERE client_msg_id = $1
         AND delivery_status NOT IN ('sent', 'cancelled')
       RETURNING id, group_id, sender_account_id, msg_id, client_msg_id, sender_platform_user_id, is_own, text, sent_at, delivery_status, fail_code`,
      [clientMsgId, code],
    );
    const row = res.rows[0];
    if (!row) return null;

    const events: WsEventFrame[] = [
      await recordEvent(client, 'message', buildMessageWsPayload(row.group_id, row)),
    ];

    if (code === 'GROUP_WRITE_FORBIDDEN') {
      const unreachableEvents = await this.markGroupUnreachableInTx(client, row.group_id);
      events.push(...unreachableEvents);
    }

    return { groupId: row.group_id, senderAccountId: row.sender_account_id, events };
  }

  async handleMessageFailedEvent(params: { clientMsgId: string; code: string }): Promise<void> {
    const outcome = await withTransaction(this.pool, (client) =>
      this.handleMessageFailedEventInTx(client, params),
    );
    if (!outcome) return;
    if (outcome.events.length > 0) {
      this.eventBus.publish(outcome.events);
    }
    if (params.code === 'ACCOUNT_SUSPENDED' && outcome.senderAccountId) {
      await this.accountService.markTerminalFromExternal(outcome.senderAccountId, 'suspended');
    }
  }

  /**
   * F1 & F2: Handles an inbound `message` event inside the caller's transaction.
   * NEVER guesses outbound identity by text matching — own messages without an existing
   * (group_id, msg_id) row are inserted as standalone `sent` rows and merged cleanly if/when
   * `message_sent` arrives with the exact `clientMsgId <-> msgId` mapping.
   */
  async handleInboundMessageEventInTx(
    client: pg.PoolClient,
    params: {
      gatewayGroupId: string;
      msgId: string;
      senderPlatformUserId: string;
      text: string;
      sentAt: string;
      mediaUrl?: string;
    },
  ): Promise<InboundMessageResult> {
    const { gatewayGroupId, msgId, senderPlatformUserId, text, sentAt, mediaUrl } = params;

    const groupRes = await client.query<{ id: string; status: string; agent_enabled: boolean }>(
      'SELECT id, status, agent_enabled FROM groups WHERE gateway_group_id = $1',
      [gatewayGroupId],
    );
    const group = groupRes.rows[0];
    if (!group) {
      return { inserted: false, events: [] };
    }

    const accRes = await client.query<{ id: string }>(
      'SELECT id FROM accounts WHERE platform_user_id = $1',
      [senderPlatformUserId],
    );
    const ownAccountId = accRes.rows[0]?.id ?? null;
    const isOwn = ownAccountId !== null;

    // Dedup by (group_id, msg_id)
    const dup = await client.query<{ id: string }>(
      'SELECT id FROM messages WHERE group_id = $1 AND msg_id = $2',
      [group.id, msgId],
    );
    if (dup.rowCount && dup.rowCount > 0) {
      if (mediaUrl) {
        await client.query(
          'UPDATE messages SET media_url = COALESCE(media_url, $2) WHERE id = $1',
          [dup.rows[0].id, mediaUrl],
        );
      }
      return { inserted: false, events: [] };
    }

    if (isOwn) {
      // F1: Insert as standalone own message (never hijack an unrelated queued row by text!)
      const insOwn = await client.query<{ id: string; sent_at: Date }>(
        `INSERT INTO messages (
           group_id, msg_id, sender_account_id, sender_platform_user_id,
           is_own, text, sent_at, delivery_status, media_url
         )
         VALUES ($1, $2, $3, $4, TRUE, $5, $6::timestamptz, 'sent', $7)
         ON CONFLICT (group_id, msg_id) WHERE msg_id IS NOT NULL DO NOTHING
         RETURNING id, sent_at`,
        [group.id, msgId, ownAccountId, senderPlatformUserId, text, sentAt, mediaUrl ?? null],
      );
      if (insOwn.rowCount === 0) {
        return { inserted: false, events: [] };
      }
      const ev = await recordEvent(
        client,
        'message',
        buildMessageWsPayload(group.id, {
          msg_id: msgId,
          client_msg_id: null,
          sender_platform_user_id: senderPlatformUserId,
          is_own: true,
          text,
          sent_at: insOwn.rows[0].sent_at,
          delivery_status: 'sent',
          fail_code: null,
        }),
      );
      return {
        inserted: true,
        groupId: group.id,
        msgId,
        senderPlatformUserId,
        text,
        sentAt,
        isOwn: true,
        mediaUrl,
        events: [ev],
      };
    }

    // External user message
    const insExt = await client.query<{ id: string; sent_at: Date }>(
      `INSERT INTO messages (
         group_id, msg_id, sender_account_id, sender_platform_user_id,
         is_own, text, sent_at, delivery_status, media_url
       )
       VALUES ($1, $2, NULL, $3, FALSE, $4, $5::timestamptz, NULL, $6)
       ON CONFLICT (group_id, msg_id) WHERE msg_id IS NOT NULL DO NOTHING
       RETURNING id, sent_at`,
      [group.id, msgId, senderPlatformUserId, text, sentAt, mediaUrl ?? null],
    );
    if (insExt.rowCount === 0) {
      return { inserted: false, events: [] };
    }

    // F2: Atomically enqueue into agent_pending_messages in the SAME transaction!
    if (group.status === 'active' && group.agent_enabled) {
      await client.query(
        `INSERT INTO agent_pending_messages (group_id, msg_id, sender_platform_user_id, text, sent_at)
         VALUES ($1, $2, $3, $4, $5::timestamptz)
         ON CONFLICT (group_id, msg_id) DO NOTHING`,
        [group.id, msgId, senderPlatformUserId, text, sentAt],
      );
    }

    const ev = await recordEvent(
      client,
      'message',
      buildMessageWsPayload(group.id, {
        msg_id: msgId,
        client_msg_id: null,
        sender_platform_user_id: senderPlatformUserId,
        is_own: false,
        text,
        sent_at: insExt.rows[0].sent_at,
        delivery_status: null,
        fail_code: null,
      }),
    );
    return {
      inserted: true,
      groupId: group.id,
      msgId,
      senderPlatformUserId,
      text,
      sentAt,
      isOwn: false,
      mediaUrl,
      events: [ev],
    };
  }

  async handleInboundMessageEvent(params: {
    gatewayGroupId: string;
    msgId: string;
    senderPlatformUserId: string;
    text: string;
    sentAt: string;
    mediaUrl?: string;
  }): Promise<InboundMessageResult> {
    const res = await withTransaction(this.pool, (client) =>
      this.handleInboundMessageEventInTx(client, params),
    );
    if (res.events.length > 0) {
      this.eventBus.publish(res.events);
    }
    return res;
  }

  startWorkers(intervalMs = 150): void {
    if (this.workerTimer) return;
    const tick = () => {
      void this.reconcileUnknownMessages()
        .then(() => this.processOutboundQueue())
        .catch(() => {});
    };
    tick();
    this.workerTimer = setInterval(tick, intervalMs);
  }

  stopWorkers(): void {
    if (this.workerTimer) {
      clearInterval(this.workerTimer);
      this.workerTimer = null;
    }
  }
}
