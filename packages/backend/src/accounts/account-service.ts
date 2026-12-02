import {
  isAllowedAccountTransition,
  isTerminalAccountStatus,
  type AccountStatus,
  type TerminalAccountStatus,
  type WsEventFrame,
} from '@kapibala/shared';
import type pg from 'pg';
import { withTransaction } from '../db/pool.js';
import { AppError, Errors } from '../errors.js';
import { recordEvent, type EventBus } from '../events/event-bus.js';
import { GatewayClient, GatewayError } from '../gateway/client.js';

export interface AccountDto {
  id: string;
  status: AccountStatus;
  platformUserId: string | null;
  rateLimitedUntil: string | null;
}

interface AccountRow {
  id: string;
  status: AccountStatus;
  platform_user_id: string | null;
  rate_limited_until: Date | null;
}

function toDto(row: AccountRow): AccountDto {
  return {
    id: row.id,
    status: row.status,
    platformUserId: row.platform_user_id,
    rateLimitedUntil: row.rate_limited_until ? row.rate_limited_until.toISOString() : null,
  };
}

export class AccountService {
  private readonly pool: pg.Pool;
  private readonly gateway: GatewayClient;
  private readonly eventBus: EventBus;
  private recoveryTimer: NodeJS.Timeout | null = null;
  private recovering = false;

  constructor(options: { pool: pg.Pool; gateway: GatewayClient; eventBus: EventBus }) {
    this.pool = options.pool;
    this.gateway = options.gateway;
    this.eventBus = options.eventBus;
  }

  async listAccounts(): Promise<AccountDto[]> {
    const res = await this.pool.query<AccountRow>(
      'SELECT id, status, platform_user_id, rate_limited_until FROM accounts ORDER BY id ASC',
    );
    return res.rows.map(toDto);
  }

  /**
   * Atomically transitions an account into a terminal state (`suspended` or `session_expired`)
   * along with ALL mandatory A1 side effects inside the caller's DB transaction:
   *  1. Update account status & clear rate_limited_until
   *  2. Remove account from all groups (group_members)
   *  3. Cancel queued outbound messages with failCode = ACCOUNT_TERMINAL
   *  4. Skip pending sequence steps assigned to this account (or linked to cancelled messages)
   *  5. Record `account_status_changed` and `account_terminal` events in `system_events`
   */
  private async applyTerminalCascadeInTx(
    client: pg.PoolClient,
    accountId: string,
    fromStatus: AccountStatus,
    terminalStatus: TerminalAccountStatus,
  ): Promise<WsEventFrame[]> {
    await client.query(
      `UPDATE accounts
       SET status = $2, rate_limited_until = NULL, version = version + 1, updated_at = NOW()
       WHERE id = $1`,
      [accountId, terminalStatus],
    );

    await client.query('DELETE FROM group_members WHERE account_id = $1', [accountId]);

    const cancelledMsgs = await client.query<{
      group_id: string;
      msg_id: string | null;
      client_msg_id: string | null;
      sender_platform_user_id: string;
      is_own: boolean;
      text: string;
      sent_at: Date;
      delivery_status: string;
      fail_code: string | null;
    }>(
      `UPDATE messages
       SET delivery_status = 'cancelled',
           fail_code = 'ACCOUNT_TERMINAL',
           updated_at = NOW()
       WHERE sender_account_id = $1
         AND delivery_status = 'queued'
       RETURNING group_id, msg_id, client_msg_id, sender_platform_user_id, is_own, text, sent_at, delivery_status, fail_code`,
      [accountId],
    );

    const msgEvents: WsEventFrame[] = [];
    for (const cm of cancelledMsgs.rows) {
      msgEvents.push(
        await recordEvent(client, 'message', {
          groupId: cm.group_id,
          msgId: cm.msg_id,
          clientMsgId: cm.client_msg_id,
          senderPlatformUserId: cm.sender_platform_user_id,
          isOwn: cm.is_own,
          text: cm.text,
          sentAt: cm.sent_at.toISOString(),
          deliveryStatus: cm.delivery_status,
          failCode: cm.fail_code,
        }),
      );
    }

    const cancelledClientIds = cancelledMsgs.rows
      .map((r) => r.client_msg_id)
      .filter((id): id is string => Boolean(id));

    if (cancelledClientIds.length > 0) {
      await client.query(
        `UPDATE sequence_run_steps
         SET status = 'skipped',
             sent_at = COALESCE(sent_at, NOW()),
             updated_at = NOW()
         WHERE status IN ('pending', 'accepted')
           AND (account_id = $1 OR client_msg_id = ANY($2::text[]))`,
        [accountId, cancelledClientIds],
      );
    } else {
      await client.query(
        `UPDATE sequence_run_steps
         SET status = 'skipped',
             sent_at = COALESCE(sent_at, NOW()),
             updated_at = NOW()
         WHERE status = 'pending'
           AND account_id = $1`,
        [accountId],
      );
    }

    const evChanged = await recordEvent(client, 'account_status_changed', {
      accountId,
      from: fromStatus,
      to: terminalStatus,
    });
    const evTerminal = await recordEvent(client, 'account_terminal', {
      accountId,
      status: terminalStatus,
    });

    return [...msgEvents, evChanged, evTerminal];
  }

  /**
   * F8: Serialize account lifecycle mutations (connect / transition) per account across
   * concurrent requests and instances so CAS losers never execute gateway side effects.
   */
  private async withAccountLock<T>(accountId: string, fn: () => Promise<T>): Promise<T> {
    const lockClient = await this.pool.connect();
    const lockKey = `account:${accountId}`;
    try {
      await lockClient.query('SELECT pg_advisory_lock(hashtext($1))', [lockKey]);
      return await fn();
    } finally {
      try {
        await lockClient.query('SELECT pg_advisory_unlock(hashtext($1))', [lockKey]);
      } catch {
        // Ignore unlock errors on broken connection
      }
      lockClient.release();
    }
  }

  async connectAccount(accountId: string): Promise<{ status: AccountStatus; platformUserId: string }> {
    return this.withAccountLock(accountId, async () => {
      const pre = await this.pool.query<AccountRow>(
        'SELECT id, status, platform_user_id, rate_limited_until FROM accounts WHERE id = $1',
        [accountId],
      );
      const existing = pre.rows[0];
      if (!existing) {
        throw Errors.notFound('ACCOUNT_NOT_FOUND', `Account ${accountId} not found`);
      }
      if (existing.status !== 'idle' && existing.status !== 'disconnected') {
        throw Errors.conflict(
          'ILLEGAL_TRANSITION',
          `Cannot connect account from status "${existing.status}"`,
        );
      }

      let platformUserId: string;
      try {
        const gwRes = await this.gateway.connectAccount(accountId);
        platformUserId = gwRes.platformUserId;
      } catch (err) {
        if (err instanceof GatewayError) {
          if (err.code === 'ACCOUNT_SUSPENDED') {
            await this.markTerminalFromExternal(accountId, 'suspended');
            throw new AppError(409, 'ACCOUNT_SUSPENDED', 'Account has been suspended by gateway');
          }
          if (err.code === 'SESSION_EXPIRED') {
            await this.markTerminalFromExternal(accountId, 'session_expired');
            throw new AppError(409, 'SESSION_EXPIRED', 'Account session expired on gateway');
          }
          throw new AppError(err.status >= 500 ? 502 : err.status, err.code, err.message);
        }
        throw err;
      }

      const events = await withTransaction(this.pool, async (client) => {
        const locked = await client.query<AccountRow>(
          'SELECT id, status, platform_user_id, rate_limited_until FROM accounts WHERE id = $1 FOR UPDATE',
          [accountId],
        );
        const row = locked.rows[0];
        if (!row) {
          throw Errors.notFound('ACCOUNT_NOT_FOUND', `Account ${accountId} not found`);
        }
        if (row.status !== existing.status) {
          throw Errors.conflict(
            'CAS_CONFLICT',
            `Account status changed concurrently from "${existing.status}" to "${row.status}"`,
          );
        }
        if (!isAllowedAccountTransition(row.status, 'online')) {
          throw Errors.conflict(
            'ILLEGAL_TRANSITION',
            `Transition from "${row.status}" to "online" is not allowed`,
          );
        }

        await client.query(
          `UPDATE accounts
           SET status = 'online',
               platform_user_id = $2,
               rate_limited_until = NULL,
               version = version + 1,
               updated_at = NOW()
           WHERE id = $1`,
          [accountId, platformUserId],
        );

        const ev = await recordEvent(client, 'account_status_changed', {
          accountId,
          from: row.status,
          to: 'online',
        });
        return [ev];
      });

      this.eventBus.publish(events);
      return { status: 'online', platformUserId };
    });
  }

  async transitionAccount(
    accountId: string,
    params: { to: AccountStatus; expectedFrom: AccountStatus },
  ): Promise<{ status: AccountStatus }> {
    const { to, expectedFrom } = params;

    return this.withAccountLock(accountId, async () => {
      // 1. Account exists check (404)
      const pre = await this.pool.query<AccountRow>(
        'SELECT id, status, platform_user_id, rate_limited_until FROM accounts WHERE id = $1',
        [accountId],
      );
      const existing = pre.rows[0];
      if (!existing) {
        throw Errors.notFound('ACCOUNT_NOT_FOUND', `Account ${accountId} not found`);
      }

      // 2. Transition matrix check (409 ILLEGAL_TRANSITION)
      if (!isAllowedAccountTransition(expectedFrom, to)) {
        throw Errors.conflict(
          'ILLEGAL_TRANSITION',
          `Transition from "${expectedFrom}" to "${to}" is not allowed`,
        );
      }

      // 3. Serialized CAS check BEFORE calling external gateway (F8: CAS losers never touch gateway)
      if (existing.status !== expectedFrom) {
        throw Errors.conflict(
          'CAS_CONFLICT',
          `Expected account status "${expectedFrom}", but current status is "${existing.status}"`,
        );
      }

      // 4. Sync external gateway state for connect / disconnect transitions
      let connectedPlatformUserId: string | null = null;
      if (to === 'online' && (expectedFrom === 'idle' || expectedFrom === 'disconnected')) {
        try {
          const gwRes = await this.gateway.connectAccount(accountId);
          connectedPlatformUserId = gwRes.platformUserId;
        } catch (err) {
          if (err instanceof GatewayError) {
            if (err.code === 'ACCOUNT_SUSPENDED') {
              await this.markTerminalFromExternal(accountId, 'suspended');
              throw Errors.conflict('CAS_CONFLICT', 'Account became suspended on gateway');
            }
            if (err.code === 'SESSION_EXPIRED') {
              await this.markTerminalFromExternal(accountId, 'session_expired');
              throw Errors.conflict('CAS_CONFLICT', 'Account session expired on gateway');
            }
            throw new AppError(err.status >= 500 ? 502 : err.status, err.code, err.message);
          }
          throw err;
        }
      } else if (to === 'disconnected' || to === 'idle') {
        try {
          await this.gateway.disconnectAccount(accountId);
        } catch (err) {
          if (err instanceof GatewayError) {
            if (err.code === 'ACCOUNT_SUSPENDED') {
              await this.markTerminalFromExternal(accountId, 'suspended');
              throw Errors.conflict('CAS_CONFLICT', 'Account became suspended on gateway');
            }
            if (err.code === 'SESSION_EXPIRED') {
              await this.markTerminalFromExternal(accountId, 'session_expired');
              throw Errors.conflict('CAS_CONFLICT', 'Account session expired on gateway');
            }
            throw new AppError(err.status >= 500 ? 502 : err.status, err.code, err.message);
          }
          throw err;
        }
      }

      // 5. Atomic CAS update + cascade inside DB transaction
      const events = await withTransaction(this.pool, async (client) => {
        const locked = await client.query<AccountRow>(
          'SELECT id, status, platform_user_id, rate_limited_until FROM accounts WHERE id = $1 FOR UPDATE',
          [accountId],
        );
        const row = locked.rows[0];
        if (!row) {
          throw Errors.notFound('ACCOUNT_NOT_FOUND', `Account ${accountId} not found`);
        }
        if (row.status !== expectedFrom) {
          throw Errors.conflict(
            'CAS_CONFLICT',
            `Expected account status "${expectedFrom}", but current status is "${row.status}"`,
          );
        }

        if (isTerminalAccountStatus(to)) {
          return this.applyTerminalCascadeInTx(client, accountId, row.status, to);
        }

        await client.query(
          `UPDATE accounts
           SET status = $2,
               platform_user_id = COALESCE($3, platform_user_id),
               rate_limited_until = CASE
                 WHEN $2 = 'rate_limited' THEN COALESCE(rate_limited_until, NOW() + INTERVAL '5 seconds')
                 ELSE NULL
               END,
               version = version + 1,
               updated_at = NOW()
           WHERE id = $1`,
          [accountId, to, connectedPlatformUserId],
        );

        const ev = await recordEvent(client, 'account_status_changed', {
          accountId,
          from: row.status,
          to,
        });
        return [ev];
      });

      this.eventBus.publish(events);
      return { status: to };
    });
  }

  /**
   * Transactional version of markTerminalFromExternal so SSE consumption can commit
   * processed_gateway_events and terminal cascade atomically in a single DB transaction (F2).
   */
  async markTerminalFromExternalInTx(
    client: pg.PoolClient,
    accountId: string,
    terminalStatus: TerminalAccountStatus,
  ): Promise<WsEventFrame[]> {
    const locked = await client.query<AccountRow>(
      'SELECT id, status, platform_user_id, rate_limited_until FROM accounts WHERE id = $1 FOR UPDATE',
      [accountId],
    );
    const row = locked.rows[0];
    if (!row) {
      return [];
    }
    if (row.status === terminalStatus || isTerminalAccountStatus(row.status)) {
      return [];
    }
    return this.applyTerminalCascadeInTx(client, accountId, row.status, terminalStatus);
  }

  /**
   * Idempotent terminal-state entry from external triggers (gateway SSE event or sync error).
   * Duplicate entry into the same terminal state is silently ignored per A1.
   */
  async markTerminalFromExternal(
    accountId: string,
    terminalStatus: TerminalAccountStatus,
  ): Promise<boolean> {
    const events = await withTransaction(this.pool, async (client) => {
      return this.markTerminalFromExternalInTx(client, accountId, terminalStatus);
    });

    if (events.length > 0) {
      this.eventBus.publish(events);
      return true;
    }
    return false;
  }

  /**
   * Marks an online account as rate_limited, or refreshes rate_limited_until if already rate_limited.
   * Refreshing rate_limited_until is NOT a state transition per A1.
   */
  async markRateLimited(accountId: string, retryAfterSeconds: number): Promise<void> {
    // Use PostgreSQL's own clock + small safety margin so we never send a few ms before
    // the gateway's rate-limit window expires (which would reset the gateway timer).
    const waitMs = Math.max(50, Math.ceil(retryAfterSeconds * 1000) + 120);

    const events = await withTransaction(this.pool, async (client) => {
      const locked = await client.query<AccountRow>(
        'SELECT id, status, platform_user_id, rate_limited_until FROM accounts WHERE id = $1 FOR UPDATE',
        [accountId],
      );
      const row = locked.rows[0];
      if (!row) return [] as WsEventFrame[];

      if (row.status === 'rate_limited') {
        await client.query(
          `UPDATE accounts
           SET rate_limited_until = NOW() + ($2 * INTERVAL '1 millisecond'), updated_at = NOW()
           WHERE id = $1`,
          [accountId, waitMs],
        );
        return [] as WsEventFrame[];
      }

      if (row.status === 'online') {
        await client.query(
          `UPDATE accounts
           SET status = 'rate_limited',
               rate_limited_until = NOW() + ($2 * INTERVAL '1 millisecond'),
               version = version + 1,
               updated_at = NOW()
           WHERE id = $1`,
          [accountId, waitMs],
        );
        const ev = await recordEvent(client, 'account_status_changed', {
          accountId,
          from: 'online',
          to: 'rate_limited',
        });
        return [ev];
      }

      return [] as WsEventFrame[];
    });

    if (events.length > 0) {
      this.eventBus.publish(events);
    }
  }

  async recoverExpiredRateLimits(): Promise<number> {
    if (this.recovering) return 0;
    this.recovering = true;
    try {
      const events = await withTransaction(this.pool, async (client) => {
        const res = await client.query<{ id: string }>(
          `SELECT id
           FROM accounts
           WHERE status = 'rate_limited'
             AND rate_limited_until IS NOT NULL
             AND rate_limited_until <= NOW()
           FOR UPDATE SKIP LOCKED`,
        );

        const emitted: WsEventFrame[] = [];
        for (const row of res.rows) {
          await client.query(
            `UPDATE accounts
             SET status = 'online',
                 rate_limited_until = NULL,
                 version = version + 1,
                 updated_at = NOW()
             WHERE id = $1 AND status = 'rate_limited'`,
            [row.id],
          );
          const ev = await recordEvent(client, 'account_status_changed', {
            accountId: row.id,
            from: 'rate_limited',
            to: 'online',
          });
          emitted.push(ev);
        }
        return emitted;
      });

      if (events.length > 0) {
        this.eventBus.publish(events);
      }
      return events.length;
    } finally {
      this.recovering = false;
    }
  }

  startRecoveryLoop(intervalMs = 200): void {
    if (this.recoveryTimer) return;
    void this.recoverExpiredRateLimits().catch(() => {});
    this.recoveryTimer = setInterval(() => {
      void this.recoverExpiredRateLimits().catch(() => {});
    }, intervalMs);
  }

  stopRecoveryLoop(): void {
    if (this.recoveryTimer) {
      clearInterval(this.recoveryTimer);
      this.recoveryTimer = null;
    }
  }
}
