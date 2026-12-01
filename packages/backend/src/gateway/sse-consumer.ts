import type pg from 'pg';
import type { AccountService } from '../accounts/account-service.js';
import type { EventBus } from '../events/event-bus.js';
import type { InboundMessageResult, MessageService } from '../messages/message-service.js';

export interface GatewaySseEvent {
  eventId: number;
  type: string;
  data: Record<string, unknown>;
}

export type ExternalMessageHook = (msg: Required<Pick<InboundMessageResult, 'groupId' | 'msgId' | 'senderPlatformUserId' | 'text' | 'sentAt'>> & { mediaUrl?: string }) => void | Promise<void>;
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
  private ephemeralSeq = -1;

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
    this.loopPromise = this.runLoop();
    this.retryTimer = setInterval(() => {
      void this.flushFailedBuffer();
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

  private async getSinceEventId(): Promise<number> {
    try {
      const res = await this.pool.query<{ last_event_id: string }>(
        "SELECT last_event_id FROM gateway_sync_state WHERE id = 'default'",
      );
      const last = Number(res.rows[0]?.last_event_id ?? 0);
      // Overlap slightly to catch any out-of-order events within the 1s window on crash/reconnect
      return last > 20 ? last - 20 : 0;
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
        typeof data.eventId === 'number'
          ? data.eventId
          : Number.parseInt(idStr, 10);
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
   * and emits an `inconsistency` WS event so operators are alerted immediately.
   */
  async handleEventSafely(ev: GatewaySseEvent): Promise<void> {
    try {
      await this.processEvent(ev);
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      this.failedBuffer.push({ event: ev, error: message });

      // Try to persist in DLQ + system_events; if DB is completely down, still push live WS alert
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
        this.eventBus.publish({
          seq: Date.now() * 1000 + Math.abs(this.ephemeralSeq--),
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
    if (this.failedBuffer.length === 0) return;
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

  private async processEvent(ev: GatewaySseEvent): Promise<void> {
    // At-least-once eventId deduplication
    const seen = await this.pool.query<{ event_id: string }>(
      'SELECT event_id FROM processed_gateway_events WHERE event_id = $1',
      [ev.eventId],
    );
    if (seen.rowCount && seen.rowCount > 0) {
      return;
    }

    const d = ev.data;
    switch (ev.type) {
      case 'message_sent': {
        await this.messageService.handleMessageSentEvent({
          clientMsgId: String(d.clientMsgId),
          msgId: String(d.msgId),
          sentAt: String(d.sentAt),
        });
        break;
      }
      case 'message_failed': {
        await this.messageService.handleMessageFailedEvent({
          clientMsgId: String(d.clientMsgId),
          code: String(d.code),
        });
        break;
      }
      case 'message': {
        const res = await this.messageService.handleInboundMessageEvent({
          gatewayGroupId: String(d.groupId),
          msgId: String(d.msgId),
          senderPlatformUserId: String(d.senderPlatformUserId),
          text: String(d.text ?? ''),
          sentAt: String(d.sentAt),
          mediaUrl: typeof d.mediaUrl === 'string' ? d.mediaUrl : undefined,
        });

        if (
          res.inserted &&
          res.isOwn === false &&
          res.groupId &&
          res.msgId &&
          res.senderPlatformUserId &&
          res.sentAt !== undefined
        ) {
          for (const hook of this.externalMessageHooks) {
            try {
              await hook({
                groupId: res.groupId,
                msgId: res.msgId,
                senderPlatformUserId: res.senderPlatformUserId,
                text: res.text ?? '',
                sentAt: res.sentAt,
                mediaUrl: res.mediaUrl,
              });
            } catch {
              // Isolate hook errors
            }
          }
        }
        break;
      }
      case 'member_joined': {
        const gatewayGroupId = String(d.groupId);
        const platformUserId = String(d.platformUserId);
        const groupRes = await this.pool.query<{ id: string }>(
          'SELECT id FROM groups WHERE gateway_group_id = $1',
          [gatewayGroupId],
        );
        const group = groupRes.rows[0];
        if (group) {
          const accRes = await this.pool.query<{ id: string }>(
            'SELECT id FROM accounts WHERE platform_user_id = $1',
            [platformUserId],
          );
          const accountId = accRes.rows[0]?.id ?? null;
          await this.pool.query(
            `INSERT INTO group_members (group_id, platform_user_id, account_id, role)
             VALUES ($1, $2, $3, 'member')
             ON CONFLICT (group_id, platform_user_id) DO NOTHING`,
            [group.id, platformUserId, accountId],
          );
        }
        for (const hook of this.memberJoinedHooks) {
          try {
            hook({ gatewayGroupId, platformUserId });
          } catch {
            // Isolate hook errors
          }
        }
        break;
      }
      case 'member_left': {
        const gatewayGroupId = String(d.groupId);
        const platformUserId = String(d.platformUserId);
        const groupRes = await this.pool.query<{ id: string }>(
          'SELECT id FROM groups WHERE gateway_group_id = $1',
          [gatewayGroupId],
        );
        const group = groupRes.rows[0];
        if (group) {
          await this.pool.query(
            'DELETE FROM group_members WHERE group_id = $1 AND platform_user_id = $2',
            [group.id, platformUserId],
          );
        }
        break;
      }
      case 'account_status': {
        const accountId = String(d.accountId);
        const status = d.status === 'suspended' ? 'suspended' : d.status === 'session_expired' ? 'session_expired' : null;
        if (status) {
          await this.accountService.markTerminalFromExternal(accountId, status);
        }
        break;
      }
    }

    await this.pool.query(
      `INSERT INTO processed_gateway_events (event_id, event_type)
       VALUES ($1, $2)
       ON CONFLICT (event_id) DO NOTHING`,
      [ev.eventId, ev.type],
    );
    await this.pool.query(
      `UPDATE gateway_sync_state
       SET last_event_id = GREATEST(last_event_id, $1), updated_at = NOW()
       WHERE id = 'default'`,
      [ev.eventId],
    );
  }
}
