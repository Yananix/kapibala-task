import type { WsEventFrame } from '@kapibala/shared';
import type pg from 'pg';
import type { AccountService } from '../accounts/account-service.js';
import { withTransaction } from '../db/pool.js';
import type { EventBus } from '../events/event-bus.js';
import type { InboundMessageResult, MessageService } from '../messages/message-service.js';

export interface GatewaySseEvent {
  eventId: number;
  type: string;
  data: Record<string, unknown>;
}

export type ExternalMessageHook = (
  msg: Required<
    Pick<InboundMessageResult, 'groupId' | 'msgId' | 'senderPlatformUserId' | 'text' | 'sentAt'>
  > & { mediaUrl?: string },
) => void | Promise<void>;
export type MemberJoinedHook = (info: { gatewayGroupId: string; platformUserId: string }) => void;

export class GatewaySseConsumer {
  private readonly pool: pg.Pool;
  private readonly gatewayUrl: string;
  private readonly accountService: AccountService;
  private readonly messageService: MessageService;
  private readonly eventBus: EventBus;

  private running = false;
  private abortController: AbortController | null = null;
  private loopPromise: Promise<void> | null = null;
  private retryTimer: NodeJS.Timeout | null = null;
  private readonly failedBuffer: Array<{ event: GatewaySseEvent; error: string }> = [];
  private readonly externalMessageHooks = new Set<ExternalMessageHook>();
  private readonly memberJoinedHooks = new Set<MemberJoinedHook>();

  constructor(options: {
    pool: pg.Pool;
    gatewayUrl: string;
    accountService: AccountService;
    messageService: MessageService;
    eventBus: EventBus;
  }) {
    this.pool = options.pool;
    this.gatewayUrl = options.gatewayUrl.replace(/\/+$/, '');
    this.accountService = options.accountService;
    this.messageService = options.messageService;
    this.eventBus = options.eventBus;
  }

  onExternalMessage(hook: ExternalMessageHook): () => void {
    this.externalMessageHooks.add(hook);
    return () => this.externalMessageHooks.delete(hook);
  }

  onMemberJoined(hook: MemberJoinedHook): () => void {
    this.memberJoinedHooks.add(hook);
    return () => this.memberJoinedHooks.delete(hook);
  }

  getBufferedFailureCount(): number {
    return this.failedBuffer.length;
  }

  start(): void {
    if (this.running) return;
    this.running = true;
    // F2: Replay any persisted unresolved DLQ rows from prior crashes immediately on startup
    void this.flushFailedBuffer().catch(() => {});
    this.loopPromise = this.runLoop();
    this.retryTimer = setInterval(() => {
      void this.flushFailedBuffer().catch(() => {});
    }, 500);
  }

  async stop(): Promise<void> {
    this.running = false;
    if (this.retryTimer) {
      clearInterval(this.retryTimer);
      this.retryTimer = null;
    }
    if (this.abortController) {
      this.abortController.abort();
      this.abortController = null;
    }
    if (this.loopPromise) {
      await this.loopPromise.catch(() => {});
      this.loopPromise = null;
    }
  }

  /**
   * F2: Compute a safe reconnect `since` watermark that NEVER skips over:
   * - any gap in `processed_gateway_events` (e.g., an event lost during a transient DB outage while
   *   a later event succeeded),
   * - any unresolved `gateway_event_dlq` row,
   * - any in-memory `failedBuffer` event, or
   * - the 1-second out-of-order window (using a 2-second lookback by timestamp).
   */
  private async getSinceEventId(): Promise<number> {
    try {
      const res = await this.pool.query<{ safe_since: string }>(
        `WITH ordered AS (
           SELECT
             event_id,
             LEAD(event_id) OVER (ORDER BY event_id ASC) AS next_id
           FROM processed_gateway_events
         ),
         bounds AS (
           SELECT MIN(event_id) AS min_id FROM processed_gateway_events
         ),
         first_gap AS (
           SELECT MIN(event_id) AS gap_before
           FROM ordered
           WHERE next_id IS NOT NULL AND next_id > event_id + 1
         )
         SELECT LEAST(
           COALESCE(
             (SELECT MIN(event_id) - 1 FROM gateway_event_dlq WHERE resolved_at IS NULL),
             9223372036854775807
           ),
           CASE
             WHEN (SELECT min_id FROM bounds) IS NULL THEN 0
             WHEN (SELECT min_id FROM bounds) > 1 THEN 0
             WHEN (SELECT gap_before FROM first_gap) IS NOT NULL THEN (SELECT gap_before FROM first_gap)
             ELSE COALESCE(
               (SELECT MAX(event_id) FROM processed_gateway_events WHERE processed_at < NOW() - INTERVAL '2 seconds'),
               0
             )
           END
         ) AS safe_since`,
      );
      const val = Number(res.rows[0]?.safe_since ?? 0);
      let safe = Number.isFinite(val) && val > 0 ? val : 0;
      for (const item of this.failedBuffer) {
        safe = Math.min(safe, Math.max(0, item.event.eventId - 1));
      }
      return safe;
    } catch {
      return 0;
    }
  }

  private async runLoop(): Promise<void> {
    let backoffMs = 150;
    while (this.running) {
      try {
        const since = await this.getSinceEventId();
        const ac = new AbortController();
        this.abortController = ac;

        const res = await fetch(`${this.gatewayUrl}/events?since=${since}`, {
          headers: { Accept: 'text/event-stream' },
          signal: ac.signal,
        });

        if (!res.ok || !res.body) {
          throw new Error(`SSE connect failed with status ${res.status}`);
        }

        backoffMs = 150;
        const reader = res.body.getReader();
        const decoder = new TextDecoder();
        let buffer = '';

        while (this.running) {
          const { value, done } = await reader.read();
          if (done) break;
          buffer += decoder.decode(value, { stream: true });

          let sepIdx = buffer.indexOf('\n\n');
          while (sepIdx !== -1) {
            const rawFrame = buffer.slice(0, sepIdx);
            buffer = buffer.slice(sepIdx + 2);
            const parsed = this.parseSseFrame(rawFrame);
            if (parsed) {
              await this.handleEventSafely(parsed);
            }
            sepIdx = buffer.indexOf('\n\n');
          }
        }
      } catch {
        if (!this.running) break;
      }

      if (this.running) {
        await new Promise((resolve) => setTimeout(resolve, backoffMs));
        backoffMs = Math.min(backoffMs * 2, 1000);
      }
    }
  }

  private parseSseFrame(rawFrame: string): GatewaySseEvent | null {
    const lines = rawFrame.split(/\r?\n/);
    let idStr = '';
    let eventType = '';
    const dataLines: string[] = [];

    for (const line of lines) {
      if (!line || line.startsWith(':')) continue;
      if (line.startsWith('id:')) {
        idStr = line.slice(3).trim();
      } else if (line.startsWith('event:')) {
        eventType = line.slice(6).trim();
      } else if (line.startsWith('data:')) {
        dataLines.push(line.slice(5).trim());
      }
    }

    if (dataLines.length === 0) return null;

    try {
      const data = JSON.parse(dataLines.join('\n')) as Record<string, unknown>;
      const eventId =
        typeof data.eventId === 'number' ? data.eventId : Number.parseInt(idStr, 10);
      const type = typeof data.type === 'string' ? data.type : eventType;
      if (!Number.isFinite(eventId) || !type) return null;
      return { eventId, type, data };
    } catch {
      return null;
    }
  }

  /**
   * Processes a single gateway event; if DB writes fail, NEVER aborts the SSE loop
   * and NEVER drops the event: buffers it for retry, records to DLQ when possible,
   * and emits an `inconsistency` WS event (using seq=0 for ephemeral DB-down alerts so
   * client seq watermarks are never poisoned — F9!).
   */
  async handleEventSafely(ev: GatewaySseEvent): Promise<void> {
    try {
      await this.processEvent(ev);
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      this.failedBuffer.push({ event: ev, error: message });

      try {
        await this.pool.query(
          `INSERT INTO gateway_event_dlq (event_id, event_type, payload, error_message)
           VALUES ($1, $2, $3::jsonb, $4)`,
          [ev.eventId, ev.type, JSON.stringify(ev.data), message],
        );
        await this.eventBus.recordAndPublish(this.pool, 'inconsistency', {
          kind: 'gateway_event_write_failed',
          ref: `event:${ev.eventId}`,
          message,
        });
      } catch {
        // F9: seq=0 marks ephemeral alert so it never advances client lastSentSeq
        this.eventBus.publish({
          seq: 0,
          type: 'inconsistency',
          payload: {
            kind: 'gateway_event_write_failed',
            ref: `event:${ev.eventId}`,
            message,
          },
        });
      }
    }
  }

  async flushFailedBuffer(): Promise<void> {
    // 1. Retry in-memory failed buffer
    if (this.failedBuffer.length > 0) {
      const batch = this.failedBuffer.splice(0, this.failedBuffer.length);
      for (const item of batch) {
        try {
          await this.processEvent(item.event);
          await this.pool
            .query(
              `UPDATE gateway_event_dlq SET resolved_at = NOW() WHERE event_id = $1 AND resolved_at IS NULL`,
              [item.event.eventId],
            )
            .catch(() => {});
        } catch {
          this.failedBuffer.push(item);
        }
      }
    }

    // 2. F2: Also replay persisted unresolved DLQ rows from prior restarts
    try {
      const dlqRows = await this.pool.query<{
        id: string;
        event_id: string;
        event_type: string;
        payload: Record<string, unknown>;
      }>(
        `SELECT id, event_id, event_type, payload
         FROM gateway_event_dlq
         WHERE resolved_at IS NULL
         ORDER BY event_id ASC
         LIMIT 50`,
      );

      for (const row of dlqRows.rows) {
        const ev: GatewaySseEvent = {
          eventId: Number(row.event_id),
          type: row.event_type,
          data: row.payload,
        };
        try {
          await this.processEvent(ev);
          await this.pool.query(
            'UPDATE gateway_event_dlq SET resolved_at = NOW() WHERE id = $1',
            [row.id],
          );
        } catch {
          await this.pool
            .query('UPDATE gateway_event_dlq SET retry_count = retry_count + 1 WHERE id = $1', [
              row.id,
            ])
            .catch(() => {});
        }
      }
    } catch {
      // DB still unavailable; retry on next interval
    }
  }

  /**
   * F2: Atomic single-transaction event consumption:
   * dedup check + domain write + agent_pending_messages + system_events + processed_gateway_events
   * all commit together, followed by post-commit WS publish & hooks.
   */
  private async processEvent(ev: GatewaySseEvent): Promise<void> {
    const d = ev.data;

    const postCommit = await withTransaction(this.pool, async (client) => {
      const claim = await client.query(
        `INSERT INTO processed_gateway_events (event_id, event_type)
         VALUES ($1, $2)
         ON CONFLICT (event_id) DO NOTHING
         RETURNING event_id`,
        [ev.eventId, ev.type],
      );
      if (claim.rowCount === 0) {
        return null;
      }

      const events: WsEventFrame[] = [];
      let externalMsg:
        | (Required<
            Pick<InboundMessageResult, 'groupId' | 'msgId' | 'senderPlatformUserId' | 'text' | 'sentAt'>
          > & { mediaUrl?: string })
        | null = null;
      let memberJoinedInfo: { gatewayGroupId: string; platformUserId: string } | null = null;
      let sentInfo: { groupId: string; clientMsgId: string; msgId: string; sentAt: string } | null =
        null;

      switch (ev.type) {
        case 'account_status': {
          const accountId = String(d.accountId);
          const status =
            d.status === 'suspended'
              ? 'suspended'
              : d.status === 'session_expired'
                ? 'session_expired'
                : null;
          if (status) {
            const accEvents = await this.accountService.markTerminalFromExternalInTx(
              client,
              accountId,
              status,
            );
            events.push(...accEvents);
          }
          break;
        }
        case 'message_sent': {
          const res = await this.messageService.handleMessageSentEventInTx(client, {
            clientMsgId: String(d.clientMsgId),
            msgId: String(d.msgId),
            sentAt: String(d.sentAt),
          });
          if (res) {
            events.push(res.ev);
            sentInfo = {
              groupId: res.groupId,
              clientMsgId: String(d.clientMsgId),
              msgId: String(d.msgId),
              sentAt: String(d.sentAt),
            };
          }
          break;
        }
        case 'message_failed': {
          const res = await this.messageService.handleMessageFailedEventInTx(client, {
            clientMsgId: String(d.clientMsgId),
            code: String(d.code),
          });
          if (res) {
            events.push(...res.events);
            if (String(d.code) === 'ACCOUNT_SUSPENDED' && res.senderAccountId) {
              const accEvents = await this.accountService.markTerminalFromExternalInTx(
                client,
                res.senderAccountId,
                'suspended',
              );
              events.push(...accEvents);
            }
          }
          break;
        }
        case 'message': {
          const res = await this.messageService.handleInboundMessageEventInTx(client, {
            gatewayGroupId: String(d.groupId),
            msgId: String(d.msgId),
            senderPlatformUserId: String(d.senderPlatformUserId),
            text: String(d.text ?? ''),
            sentAt: String(d.sentAt),
            mediaUrl: typeof d.mediaUrl === 'string' ? d.mediaUrl : undefined,
          });
          events.push(...res.events);
          if (
            res.inserted &&
            res.isOwn === false &&
            res.groupId &&
            res.msgId &&
            res.senderPlatformUserId &&
            res.sentAt !== undefined
          ) {
            externalMsg = {
              groupId: res.groupId,
              msgId: res.msgId,
              senderPlatformUserId: res.senderPlatformUserId,
              text: res.text ?? '',
              sentAt: res.sentAt,
              mediaUrl: res.mediaUrl,
            };
          }
          break;
        }
        case 'member_joined': {
          const gatewayGroupId = String(d.groupId);
          const platformUserId = String(d.platformUserId);
          const groupRes = await client.query<{ id: string }>(
            'SELECT id FROM groups WHERE gateway_group_id = $1',
            [gatewayGroupId],
          );
          const group = groupRes.rows[0];
          if (group) {
            // F2: Guard against out-of-order member_joined arriving after a newer member_left
            const wm = await client.query<{ last_event_id: string }>(
              `SELECT last_event_id FROM group_member_event_watermarks
               WHERE group_id = $1 AND platform_user_id = $2 FOR UPDATE`,
              [group.id, platformUserId],
            );
            const prevEventId = Number(wm.rows[0]?.last_event_id ?? 0);
            if (ev.eventId > prevEventId) {
              await client.query(
                `INSERT INTO group_member_event_watermarks (group_id, platform_user_id, last_event_id)
                 VALUES ($1, $2, $3)
                 ON CONFLICT (group_id, platform_user_id)
                 DO UPDATE SET last_event_id = EXCLUDED.last_event_id, updated_at = NOW()`,
                [group.id, platformUserId, ev.eventId],
              );
              const accRes = await client.query<{ id: string }>(
                'SELECT id FROM accounts WHERE platform_user_id = $1',
                [platformUserId],
              );
              const accountId = accRes.rows[0]?.id ?? null;
              await client.query(
                `INSERT INTO group_members (group_id, platform_user_id, account_id, role)
                 VALUES ($1, $2, $3, 'member')
                 ON CONFLICT (group_id, platform_user_id) DO NOTHING`,
                [group.id, platformUserId, accountId],
              );
            }
          }
          memberJoinedInfo = { gatewayGroupId, platformUserId };
          break;
        }
        case 'member_left': {
          const gatewayGroupId = String(d.groupId);
          const platformUserId = String(d.platformUserId);
          const groupRes = await client.query<{ id: string }>(
            'SELECT id FROM groups WHERE gateway_group_id = $1',
            [gatewayGroupId],
          );
          const group = groupRes.rows[0];
          if (group) {
            const wm = await client.query<{ last_event_id: string }>(
              `SELECT last_event_id FROM group_member_event_watermarks
               WHERE group_id = $1 AND platform_user_id = $2 FOR UPDATE`,
              [group.id, platformUserId],
            );
            const prevEventId = Number(wm.rows[0]?.last_event_id ?? 0);
            if (ev.eventId > prevEventId) {
              await client.query(
                `INSERT INTO group_member_event_watermarks (group_id, platform_user_id, last_event_id)
                 VALUES ($1, $2, $3)
                 ON CONFLICT (group_id, platform_user_id)
                 DO UPDATE SET last_event_id = EXCLUDED.last_event_id, updated_at = NOW()`,
                [group.id, platformUserId, ev.eventId],
              );
              await client.query(
                'DELETE FROM group_members WHERE group_id = $1 AND platform_user_id = $2',
                [group.id, platformUserId],
              );
            }
          }
          break;
        }
      }

      await client.query(
        `UPDATE gateway_sync_state
         SET last_event_id = GREATEST(last_event_id, $1), updated_at = NOW()
         WHERE id = 'default'`,
        [ev.eventId],
      );

      return { events, externalMsg, memberJoinedInfo, sentInfo };
    });

    if (!postCommit) return;

    if (postCommit.events.length > 0) {
      this.eventBus.publish(postCommit.events);
    }
    if (postCommit.memberJoinedInfo) {
      for (const hook of this.memberJoinedHooks) {
        try {
          hook(postCommit.memberJoinedInfo);
        } catch {
          // Isolate hook errors
        }
      }
    }
    if (postCommit.externalMsg) {
      for (const hook of this.externalMessageHooks) {
        try {
          await hook(postCommit.externalMsg);
        } catch {
          // Pending message is already atomically persisted in DB for recovery
        }
      }
    }
    if (postCommit.sentInfo) {
      this.messageService.notifyMessageSent(postCommit.sentInfo);
      void this.messageService.triggerDispatch();
    }
  }
}
