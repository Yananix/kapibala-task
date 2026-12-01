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
  delivery_status: DeliveryStatus | null;
  fail_code: string | null;
}

interface CursorPayload {
  sentAt: string;
  id: string;
}

function encodeCursor(sentAt: Date, id: string): string {
  const payload: CursorPayload = { sentAt: sentAt.toISOString(), id };
  return Buffer.from(JSON.stringify(payload), 'utf8').toString('base64url');
}

function decodeCursor(cursor: string): CursorPayload {
  try {
    const raw = JSON.parse(Buffer.from(cursor, 'base64url').toString('utf8')) as Partial<CursorPayload>;
    if (typeof raw.sentAt !== 'string' || typeof raw.id !== 'string' || Number.isNaN(Date.parse(raw.sentAt))) {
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

export interface InboundMessageResult {
  inserted: boolean;
  groupId?: string;
  msgId?: string;
  senderPlatformUserId?: string;
  text?: string;
  sentAt?: string;
  isOwn?: boolean;
  mediaUrl?: string;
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
  private onMessageSentListeners = new Set<(info: { groupId: string; clientMsgId: string; msgId: string; sentAt: string }) => void>();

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

  async enqueueSend(params: {
    groupId: string;
    accountId: string;
    text: string;
    clientMsgId?: string;
  }): Promise<{ clientMsgId: string }> {
    const { groupId, accountId, text } = params;
    const clientMsgId = params.clientMsgId ?? randomUUID();

    const events = await withTransaction(this.pool, async (client) => {
      const groupRes = await client.query<{ id: string; status: string }>(
        'SELECT id, status FROM groups WHERE id = $1',
        [groupId],
      );
      const group = groupRes.rows[0];
      if (!group) {
        throw Errors.notFound('GROUP_NOT_FOUND', `Group ${groupId} not found`);
      }
      if (group.status !== 'active') {
        throw Errors.conflict('GROUP_UNREACHABLE', `Group ${groupId} is ${group.status}`);
      }

      const accRes = await client.query<{ id: string; status: string; platform_user_id: string | null }>(
        'SELECT id, status, platform_user_id FROM accounts WHERE id = $1',
        [accountId],
      );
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

      await client.query(
        `INSERT INTO messages (
           group_id, client_msg_id, sender_account_id, sender_platform_user_id,
           is_own, text, sent_at, delivery_status
         )
         VALUES ($1, $2, $3, $4, TRUE, $5, NOW(), 'queued')`,
        [groupId, clientMsgId, accountId, acc.platform_user_id ?? member.platform_user_id, text],
      );

      const ev = await recordEvent(client, 'message', {
        groupId,
        msgId: null,
        clientMsgId,
        isOwn: true,
      });
      return [ev];
    });

    this.eventBus.publish(events);

    // Kick off immediate dispatch attempt in background
    void this.processOutboundQueue().catch(() => {});

    return { clientMsgId };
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

    const res = cursor
      ? await this.pool.query<MessageRow>(
          `SELECT id, group_id, msg_id, client_msg_id, sender_account_id, sender_platform_user_id,
                  is_own, text, sent_at, delivery_status, fail_code
           FROM messages
           WHERE group_id = $1
             AND (sent_at < $2::timestamptz OR (sent_at = $2::timestamptz AND id < $3::bigint))
           ORDER BY sent_at DESC, id DESC
           LIMIT $4`,
          [params.groupId, cursor.sentAt, cursor.id, limit + 1],
        )
      : await this.pool.query<MessageRow>(
          `SELECT id, group_id, msg_id, client_msg_id, sender_account_id, sender_platform_user_id,
                  is_own, text, sent_at, delivery_status, fail_code
           FROM messages
           WHERE group_id = $1
           ORDER BY sent_at DESC, id DESC
           LIMIT $2`,
          [params.groupId, limit + 1],
        );

    const hasMore = res.rows.length > limit;
    const pageRows = hasMore ? res.rows.slice(0, limit) : res.rows;
    const lastRow = pageRows[pageRows.length - 1];
    const nextCursor = hasMore && lastRow ? encodeCursor(lastRow.sent_at, lastRow.id) : null;

    return {
      items: pageRows.map(toDto),
      nextCursor,
    };
  }

  async markGroupUnreachable(groupId: string): Promise<void> {
    const events = await withTransaction(this.pool, async (client) => {
      const emitted: WsEventFrame[] = [];
      await client.query(
        `UPDATE groups SET status = 'unreachable', updated_at = NOW() WHERE id = $1 AND status = 'active'`,
        [groupId],
      );

      // Stop any running sequence runs for this group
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

      // Cancel any other queued outbound messages for this unreachable group
      await client.query(
        `UPDATE messages
         SET delivery_status = 'cancelled', fail_code = 'GROUP_UNREACHABLE', updated_at = NOW()
         WHERE group_id = $1 AND delivery_status = 'queued' AND dispatch_started_at IS NULL`,
        [groupId],
      );

      return emitted;
    });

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

    try {
      await this.gateway.sendMessage(row.gateway_group_id, {
        accountId: row.sender_account_id,
        clientMsgId: row.client_msg_id,
        text: row.text,
      });

      // Only advance queued -> accepted (never regress if SSE message_sent already set sent)
      await this.pool.query(
        `UPDATE messages
         SET delivery_status = 'accepted', updated_at = NOW()
         WHERE id = $1 AND delivery_status = 'queued'`,
        [row.id],
      );
    } catch (err) {
      if (!(err instanceof GatewayError)) {
        await this.pool.query(
          `UPDATE messages
           SET delivery_status = 'unknown', timeout_at = COALESCE(timeout_at, NOW()), updated_at = NOW()
           WHERE id = $1 AND delivery_status = 'queued'`,
          [row.id],
        );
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
          await this.pool.query(
            `UPDATE messages
             SET delivery_status = 'failed', fail_code = 'GROUP_WRITE_FORBIDDEN', updated_at = NOW()
             WHERE id = $1 AND delivery_status IN ('queued', 'accepted', 'unknown')`,
            [row.id],
          );
          await this.markGroupUnreachable(row.group_id);
          break;
        }
        case 'SENDER_NOT_IN_GROUP':
        case 'ACCOUNT_OFFLINE': {
          await this.pool.query(
            `UPDATE messages
             SET delivery_status = 'failed', fail_code = $2, updated_at = NOW()
             WHERE id = $1 AND delivery_status IN ('queued', 'accepted', 'unknown')`,
            [row.id, err.code],
          );
          break;
        }
        case 'NETWORK_TIMEOUT': {
          await this.pool.query(
            `UPDATE messages
             SET delivery_status = 'unknown', timeout_at = COALESCE(timeout_at, NOW()), updated_at = NOW()
             WHERE id = $1 AND delivery_status = 'queued'`,
            [row.id],
          );
          break;
        }
        case 'SERVICE_UNAVAILABLE': {
          // Gateway rejected before accepting; keep queued for next tick
          await this.pool.query(
            `UPDATE messages
             SET dispatch_started_at = NULL, updated_at = NOW()
             WHERE id = $1 AND delivery_status = 'queued'`,
            [row.id],
          );
          break;
        }
        default: {
          await this.pool.query(
            `UPDATE messages
             SET delivery_status = 'failed', fail_code = $2, updated_at = NOW()
             WHERE id = $1 AND delivery_status IN ('queued', 'accepted', 'unknown')`,
            [row.id, err.code],
          );
        }
      }
    }
  }

  async reconcileUnknownMessages(): Promise<void> {
    if (this.reconciling) return;
    this.reconciling = true;
    try {
      // Promote any stale mid-flight rows left over from a prior crash into 'unknown'
      await this.pool.query(
        `UPDATE messages
         SET delivery_status = 'unknown',
             timeout_at = COALESCE(timeout_at, dispatch_started_at, NOW()),
             updated_at = NOW()
         WHERE delivery_status = 'queued'
           AND dispatch_started_at IS NOT NULL
           AND dispatch_started_at < NOW() - INTERVAL '3 seconds'`,
      );

      const unknownRows = await this.pool.query<{
        id: string;
        group_id: string;
        gateway_group_id: string;
        client_msg_id: string;
        retry_count: number;
        timeout_at: Date;
      }>(
        `SELECT m.id, m.group_id, g.gateway_group_id, m.client_msg_id, m.retry_count,
                COALESCE(m.timeout_at, m.updated_at) AS timeout_at
         FROM messages m
         JOIN groups g ON g.id = m.group_id
         WHERE m.delivery_status = 'unknown'`,
      );

      for (const row of unknownRows.rows) {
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
            continue;
          }

          // Confirmed 404: only act once > 2s after timeout_at (gateway convergence window)
          const elapsedMs = Date.now() - row.timeout_at.getTime();
          if (elapsedMs < this.timeoutConfirmMs) {
            continue;
          }

          if (row.retry_count < 1) {
            // Re-queue for one single retry with the SAME clientMsgId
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
            await this.pool.query(
              `UPDATE messages
               SET delivery_status = 'failed',
                   fail_code = 'NETWORK_TIMEOUT',
                   timeout_at = NULL,
                   updated_at = NOW()
               WHERE id = $1 AND delivery_status = 'unknown'`,
              [row.id],
            );
          }
        } catch (err) {
          if (err instanceof GatewayError && err.status === 503) {
            // Stay unknown while by-client-id is unavailable; resolve on recovery
            continue;
          }
        }
      }
    } finally {
      this.reconciling = false;
    }
  }

  async handleMessageSentEvent(params: {
    clientMsgId: string;
    msgId: string;
    sentAt: string;
  }): Promise<void> {
    const { clientMsgId, msgId, sentAt } = params;

    const outcome = await withTransaction(this.pool, async (client) => {
      const res = await client.query<{ id: string; group_id: string }>(
        `SELECT id, group_id FROM messages WHERE client_msg_id = $1 FOR UPDATE`,
        [clientMsgId],
      );
      const row = res.rows[0];
      if (!row) {
        return null;
      }

      // If an echo row with the same (group_id, msg_id) already exists under a different id, remove the duplicate echo
      await client.query(
        `DELETE FROM messages WHERE group_id = $1 AND msg_id = $2 AND id <> $3`,
        [row.group_id, msgId, row.id],
      );

      await client.query(
        `UPDATE messages
         SET msg_id = $2,
             sent_at = $3::timestamptz,
             delivery_status = 'sent',
             fail_code = NULL,
             timeout_at = NULL,
             updated_at = NOW()
         WHERE id = $1`,
        [row.id, msgId, sentAt],
      );

      const ev = await recordEvent(client, 'message', {
        groupId: row.group_id,
        msgId,
        isOwn: true,
      });
      return { groupId: row.group_id, ev };
    });

    if (outcome) {
      this.eventBus.publish(outcome.ev);
      for (const listener of this.onMessageSentListeners) {
        try {
          listener({ groupId: outcome.groupId, clientMsgId, msgId, sentAt });
        } catch {
          // Isolate listener errors
        }
      }
    }
  }

  async handleMessageFailedEvent(params: { clientMsgId: string; code: string }): Promise<void> {
    const { clientMsgId, code } = params;
    const res = await this.pool.query<{ id: string; group_id: string; sender_account_id: string | null }>(
      `UPDATE messages
       SET delivery_status = 'failed', fail_code = $2, timeout_at = NULL, updated_at = NOW()
       WHERE client_msg_id = $1
         AND delivery_status NOT IN ('sent', 'cancelled')
       RETURNING id, group_id, sender_account_id`,
      [clientMsgId, code],
    );
    const row = res.rows[0];
    if (!row) return;

    if (code === 'GROUP_WRITE_FORBIDDEN') {
      await this.markGroupUnreachable(row.group_id);
    } else if (code === 'ACCOUNT_SUSPENDED' && row.sender_account_id) {
      await this.accountService.markTerminalFromExternal(row.sender_account_id, 'suspended');
    }
  }

  async handleInboundMessageEvent(params: {
    gatewayGroupId: string;
    msgId: string;
    senderPlatformUserId: string;
    text: string;
    sentAt: string;
    mediaUrl?: string;
  }): Promise<InboundMessageResult> {
    const { gatewayGroupId, msgId, senderPlatformUserId, text, sentAt, mediaUrl } = params;

    const result = await withTransaction(this.pool, async (client) => {
      const groupRes = await client.query<{ id: string }>(
        'SELECT id FROM groups WHERE gateway_group_id = $1',
        [gatewayGroupId],
      );
      const group = groupRes.rows[0];
      if (!group) {
        return { inserted: false, events: [] as WsEventFrame[] };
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
        return { inserted: false, events: [] as WsEventFrame[] };
      }

      if (isOwn) {
        // Handle out-of-order echo arriving before message_sent: match pending outbound row
        const pendingOwn = await client.query<{ id: string }>(
          `SELECT id FROM messages
           WHERE group_id = $1
             AND sender_platform_user_id = $2
             AND text = $3
             AND is_own = TRUE
             AND msg_id IS NULL
             AND delivery_status IN ('queued', 'accepted', 'unknown')
           ORDER BY id ASC
           LIMIT 1
           FOR UPDATE`,
          [group.id, senderPlatformUserId, text],
        );

        if (pendingOwn.rows[0]) {
          await client.query(
            `UPDATE messages
             SET msg_id = $2,
                 sent_at = $3::timestamptz,
                 delivery_status = 'sent',
                 fail_code = NULL,
                 timeout_at = NULL,
                 media_url = COALESCE(media_url, $4),
                 updated_at = NOW()
             WHERE id = $1`,
            [pendingOwn.rows[0].id, msgId, sentAt, mediaUrl ?? null],
          );
          const ev = await recordEvent(client, 'message', {
            groupId: group.id,
            msgId,
            isOwn: true,
          });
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

        // Backfilled message from an offline service account
        const insOwn = await client.query<{ id: string }>(
          `INSERT INTO messages (
             group_id, msg_id, sender_account_id, sender_platform_user_id,
             is_own, text, sent_at, delivery_status, media_url
           )
           VALUES ($1, $2, $3, $4, TRUE, $5, $6::timestamptz, 'sent', $7)
           ON CONFLICT (group_id, msg_id) WHERE msg_id IS NOT NULL DO NOTHING
           RETURNING id`,
          [group.id, msgId, ownAccountId, senderPlatformUserId, text, sentAt, mediaUrl ?? null],
        );
        if (insOwn.rowCount === 0) {
          return { inserted: false, events: [] as WsEventFrame[] };
        }
        const ev = await recordEvent(client, 'message', {
          groupId: group.id,
          msgId,
          isOwn: true,
        });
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
      const insExt = await client.query<{ id: string }>(
        `INSERT INTO messages (
           group_id, msg_id, sender_account_id, sender_platform_user_id,
           is_own, text, sent_at, delivery_status, media_url
         )
         VALUES ($1, $2, NULL, $3, FALSE, $4, $5::timestamptz, NULL, $6)
         ON CONFLICT (group_id, msg_id) WHERE msg_id IS NOT NULL DO NOTHING
         RETURNING id`,
        [group.id, msgId, senderPlatformUserId, text, sentAt, mediaUrl ?? null],
      );
      if (insExt.rowCount === 0) {
        return { inserted: false, events: [] as WsEventFrame[] };
      }

      const ev = await recordEvent(client, 'message', {
        groupId: group.id,
        msgId,
        isOwn: false,
      });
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
    });

    if (result.events.length > 0) {
      this.eventBus.publish(result.events);
    }

    const { events: _events, ...summary } = result;
    return summary;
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
