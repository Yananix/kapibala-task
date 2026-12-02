import { randomUUID } from 'node:crypto';
import type { GroupMemberRole, GroupStatus, JobStatus } from '@kapibala/shared';
import type pg from 'pg';
import { withTransaction } from '../db/pool.js';
import { Errors } from '../errors.js';
import { GatewayClient, GatewayError } from '../gateway/client.js';
import type { GatewaySseConsumer } from '../gateway/sse-consumer.js';

export interface GroupMemberDto {
  accountId: string | null;
  platformUserId: string;
  role: GroupMemberRole;
}

export interface GroupDto {
  id: string;
  gatewayGroupId: string;
  status: GroupStatus;
  creatorAccountId: string;
  agentEnabled: boolean;
  autoKickEnabled: boolean;
  members: GroupMemberDto[];
  activeSequenceRunId: string | null;
  activeAgentRunId: string | null;
}

export interface JobErrorItem {
  step: string;
  code: string;
}

export interface JobDto {
  status: JobStatus;
  errors: JobErrorItem[];
  groupId?: string | null;
}

interface GroupRow {
  id: string;
  gateway_group_id: string;
  status: GroupStatus;
  creator_account_id: string;
  agent_enabled: boolean;
  auto_kick_enabled: boolean;
}

interface CreateGroupJobState {
  groupId?: string;
  gatewayGroupId?: string;
  inviteLink?: string;
  readyAfterMs?: number;
  joinedAccountIds?: string[];
  promoted?: boolean;
}

function sleep(ms: number): Promise<void> {
  if (ms <= 0) return Promise.resolve();
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export class GroupService {
  private readonly pool: pg.Pool;
  private readonly gateway: GatewayClient;
  private readonly sseConsumer: GatewaySseConsumer;
  private readonly joinTimeoutMs: number;
  private readonly instanceId = `inst_${randomUUID()}`;
  private readonly activeJobIds = new Set<string>();
  private readonly activeJobPromises = new Set<Promise<void>>();
  private leasePoller: NodeJS.Timeout | null = null;
  private stopped = false;
  private activeAgentRunLookup?: (groupId: string) => Promise<string | null>;

  constructor(options: {
    pool: pg.Pool;
    gateway: GatewayClient;
    sseConsumer: GatewaySseConsumer;
    joinTimeoutMs?: number;
  }) {
    this.pool = options.pool;
    this.gateway = options.gateway;
    this.sseConsumer = options.sseConsumer;
    this.joinTimeoutMs = options.joinTimeoutMs ?? 10_000;
  }

  setActiveAgentRunLookup(fn: (groupId: string) => Promise<string | null>): void {
    this.activeAgentRunLookup = fn;
  }

  startLeasePoller(intervalMs = 1000): void {
    if (this.leasePoller) return;
    this.stopped = false;
    void this.resumeRunningJobs().catch(() => {});
    this.leasePoller = setInterval(() => {
      void this.tickJobLeases().catch(() => {});
    }, intervalMs);
  }

  stopLeasePoller(): void {
    this.stopped = true;
    if (this.leasePoller) {
      clearInterval(this.leasePoller);
      this.leasePoller = null;
    }
  }

  private async tickJobLeases(): Promise<void> {
    if (this.stopped) return;
    const activeIds = Array.from(this.activeJobIds);
    if (activeIds.length > 0) {
      await this.pool
        .query(
          `UPDATE jobs
           SET lease_until = NOW() + INTERVAL '5 seconds', updated_at = NOW()
           WHERE id = ANY($1::text[]) AND status = 'running' AND lease_owner = $2`,
          [activeIds, this.instanceId],
        )
        .catch(() => {});
    }
    await this.resumeRunningJobs();
  }

  async waitForIdleJobs(): Promise<void> {
    this.stopLeasePoller();
    await Promise.allSettled(Array.from(this.activeJobPromises));
  }

  private trackJob(jobId: string, promise: Promise<void>): void {
    this.activeJobIds.add(jobId);
    const safePromise = promise.catch(() => {});
    this.activeJobPromises.add(safePromise);
    void safePromise.finally(() => {
      this.activeJobIds.delete(jobId);
      this.activeJobPromises.delete(safePromise);
    });
  }

  /**
   * F3: Reclaims and resumes any `running` create_group or leave_all jobs whose lease is
   * unclaimed or expired (called both at boot and periodically via startLeasePoller).
   */
  async resumeRunningJobs(): Promise<void> {
    if (this.stopped) return;
    const activeIds = Array.from(this.activeJobIds);
    const res = await this.pool.query<{
      id: string;
      type: 'create_group' | 'leave_all';
      payload: Record<string, unknown>;
      state: CreateGroupJobState;
      group_id: string | null;
    }>(
      `UPDATE jobs
       SET lease_owner = $1,
           lease_until = NOW() + INTERVAL '5 seconds',
           updated_at = NOW()
       WHERE status = 'running'
         AND NOT (id = ANY($2::text[]))
         AND (lease_until IS NULL OR lease_until <= NOW() OR lease_owner = $1)
       RETURNING id, type, payload, state, group_id`,
      [this.instanceId, activeIds],
    );

    for (const row of res.rows) {
      if (this.activeJobIds.has(row.id)) continue;
      if (row.type === 'create_group') {
        const creatorAccountId = String(row.payload.creatorAccountId ?? '');
        const memberAccountIds = Array.isArray(row.payload.memberAccountIds)
          ? (row.payload.memberAccountIds as string[])
          : [];
        const allIds = [creatorAccountId, ...memberAccountIds].filter(Boolean);
        const accRes = await this.pool.query<{
          id: string;
          status: string;
          platform_user_id: string | null;
        }>('SELECT id, status, platform_user_id FROM accounts WHERE id = ANY($1::text[])', [allIds]);
        const accMap = new Map(accRes.rows.map((r) => [r.id, r]));

        const task = this.executeCreateGroupJob(
          row.id,
          creatorAccountId,
          memberAccountIds,
          accMap,
          row.state ?? {},
        );
        this.trackJob(row.id, task);
      } else if (row.type === 'leave_all') {
        const gid = row.group_id ?? String(row.payload.groupId ?? '');
        const groupRes = await this.pool.query<GroupRow>(
          `SELECT id, gateway_group_id, status, creator_account_id, agent_enabled, auto_kick_enabled
           FROM groups WHERE id = $1`,
          [gid],
        );
        if (groupRes.rows[0]) {
          const task = this.executeLeaveAllJob(row.id, groupRes.rows[0]);
          this.trackJob(row.id, task);
        } else {
          await this.pool.query(
            `UPDATE jobs SET status = 'failed', errors = $2::jsonb, lease_owner = NULL, lease_until = NULL, updated_at = NOW() WHERE id = $1`,
            [row.id, JSON.stringify([{ step: 'leave', code: 'GROUP_NOT_FOUND' }])],
          );
        }
      }
    }
  }

  private async hydrateGroup(row: GroupRow): Promise<GroupDto> {
    const [membersRes, seqRes, activeAgentRunId] = await Promise.all([
      row.status === 'left'
        ? Promise.resolve({ rows: [] as Array<{ account_id: string | null; platform_user_id: string; role: GroupMemberRole }> })
        : this.pool.query<{
            account_id: string | null;
            platform_user_id: string;
            role: GroupMemberRole;
          }>(
            `SELECT account_id, platform_user_id, role
             FROM group_members
             WHERE group_id = $1
             ORDER BY
               CASE role WHEN 'creator' THEN 0 WHEN 'admin' THEN 1 ELSE 2 END,
               platform_user_id ASC`,
            [row.id],
          ),
      this.pool.query<{ id: string }>(
        `SELECT id FROM sequence_runs WHERE group_id = $1 AND status = 'running' LIMIT 1`,
        [row.id],
      ),
      this.activeAgentRunLookup ? this.activeAgentRunLookup(row.id) : Promise.resolve(null),
    ]);

    return {
      id: row.id,
      gatewayGroupId: row.gateway_group_id,
      status: row.status,
      creatorAccountId: row.creator_account_id,
      agentEnabled: row.agent_enabled,
      autoKickEnabled: row.auto_kick_enabled,
      members: membersRes.rows.map((m) => ({
        accountId: m.account_id,
        platformUserId: m.platform_user_id,
        role: m.role,
      })),
      activeSequenceRunId: seqRes.rows[0]?.id ?? null,
      activeAgentRunId,
    };
  }

  async listGroups(): Promise<GroupDto[]> {
    const res = await this.pool.query<GroupRow>(
      `SELECT id, gateway_group_id, status, creator_account_id, agent_enabled, auto_kick_enabled
       FROM groups
       ORDER BY created_at DESC`,
    );
    return Promise.all(res.rows.map((row) => this.hydrateGroup(row)));
  }

  async getGroup(groupId: string): Promise<GroupDto> {
    const res = await this.pool.query<GroupRow>(
      `SELECT id, gateway_group_id, status, creator_account_id, agent_enabled, auto_kick_enabled
       FROM groups
       WHERE id = $1`,
      [groupId],
    );
    const row = res.rows[0];
    if (!row) {
      throw Errors.notFound('GROUP_NOT_FOUND', `Group ${groupId} not found`);
    }
    return this.hydrateGroup(row);
  }

  async updateGroupSettings(
    groupId: string,
    patch: { agentEnabled?: boolean; autoKickEnabled?: boolean },
  ): Promise<GroupDto> {
    const res = await this.pool.query<GroupRow>(
      `UPDATE groups
       SET agent_enabled = COALESCE($2, agent_enabled),
           auto_kick_enabled = COALESCE($3, auto_kick_enabled),
           updated_at = NOW()
       WHERE id = $1
       RETURNING id, gateway_group_id, status, creator_account_id, agent_enabled, auto_kick_enabled`,
      [groupId, patch.agentEnabled ?? null, patch.autoKickEnabled ?? null],
    );
    const row = res.rows[0];
    if (!row) {
      throw Errors.notFound('GROUP_NOT_FOUND', `Group ${groupId} not found`);
    }
    return this.hydrateGroup(row);
  }

  async getJob(jobId: string): Promise<JobDto> {
    const res = await this.pool.query<{
      status: JobStatus;
      errors: JobErrorItem[];
      group_id: string | null;
    }>('SELECT status, errors, group_id FROM jobs WHERE id = $1', [jobId]);
    const row = res.rows[0];
    if (!row) {
      throw Errors.notFound('JOB_NOT_FOUND', `Job ${jobId} not found`);
    }
    return {
      status: row.status,
      errors: Array.isArray(row.errors) ? row.errors : [],
      groupId: row.group_id,
    };
  }

  async startCreateGroupJob(params: {
    creatorAccountId: string;
    memberAccountIds: string[];
    idempotencyKey?: string;
  }): Promise<{ jobId: string }> {
    const { creatorAccountId, memberAccountIds, idempotencyKey } = params;

    if (memberAccountIds.length === 0) {
      throw Errors.validation('memberAccountIds must contain at least 1 account');
    }
    if (memberAccountIds.includes(creatorAccountId)) {
      throw Errors.validation('memberAccountIds must not include creatorAccountId');
    }
    const uniqueMembers = Array.from(new Set(memberAccountIds));
    if (uniqueMembers.length !== memberAccountIds.length) {
      throw Errors.validation('memberAccountIds must not contain duplicates');
    }

    const matchesExistingPayload = (payload: {
      creatorAccountId?: string;
      memberAccountIds?: string[];
    }): boolean =>
      payload.creatorAccountId === creatorAccountId &&
      Array.isArray(payload.memberAccountIds) &&
      payload.memberAccountIds.length === uniqueMembers.length &&
      payload.memberAccountIds.every((m, idx) => m === uniqueMembers[idx]);

    // Check idempotency key BEFORE validating account status so retries remain idempotent even if accounts change state
    if (idempotencyKey) {
      const existingRes = await this.pool.query<{
        id: string;
        payload: { creatorAccountId?: string; memberAccountIds?: string[] };
      }>(
        "SELECT id, payload FROM jobs WHERE type = 'create_group' AND idempotency_key = $1",
        [idempotencyKey],
      );
      const existing = existingRes.rows[0];
      if (existing) {
        if (matchesExistingPayload(existing.payload ?? {})) {
          return { jobId: existing.id };
        }
        throw Errors.conflict(
          'IDEMPOTENCY_CONFLICT',
          `idempotencyKey ${idempotencyKey} was already used with a different create_group payload`,
        );
      }
    }

    const allIds = [creatorAccountId, ...uniqueMembers];
    const accRes = await this.pool.query<{
      id: string;
      status: string;
      platform_user_id: string | null;
    }>('SELECT id, status, platform_user_id FROM accounts WHERE id = ANY($1::text[])', [allIds]);

    const accMap = new Map(accRes.rows.map((r) => [r.id, r]));
    for (const id of allIds) {
      const acc = accMap.get(id);
      if (!acc || acc.status !== 'online' || !acc.platform_user_id) {
        throw Errors.unprocessable(
          'ACCOUNT_NOT_ONLINE',
          `Account ${id} must be online before creating a group`,
          { accountId: id },
        );
      }
    }

    const jobId = `job_${randomUUID()}`;
    const ins = await this.pool.query<{ id: string }>(
      `INSERT INTO jobs (id, type, status, payload, state, errors, lease_owner, lease_until, idempotency_key)
       VALUES ($1, 'create_group', 'running', $2::jsonb, '{}'::jsonb, '[]'::jsonb, $3, NOW() + INTERVAL '5 seconds', $4)
       ON CONFLICT (type, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
       RETURNING id`,
      [
        jobId,
        JSON.stringify({ creatorAccountId, memberAccountIds: uniqueMembers }),
        this.instanceId,
        idempotencyKey ?? null,
      ],
    );

    if (ins.rowCount === 0 && idempotencyKey) {
      const existingRes = await this.pool.query<{
        id: string;
        payload: { creatorAccountId?: string; memberAccountIds?: string[] };
      }>(
        "SELECT id, payload FROM jobs WHERE type = 'create_group' AND idempotency_key = $1",
        [idempotencyKey],
      );
      const existing = existingRes.rows[0];
      if (existing && matchesExistingPayload(existing.payload ?? {})) {
        return { jobId: existing.id };
      }
      throw Errors.conflict(
        'IDEMPOTENCY_CONFLICT',
        `idempotencyKey ${idempotencyKey} was already used with a different create_group payload`,
      );
    }

    const task = this.executeCreateGroupJob(jobId, creatorAccountId, uniqueMembers, accMap, {});
    this.trackJob(jobId, task);

    return { jobId };
  }

  private async saveJobState(jobId: string, state: CreateGroupJobState, groupId?: string | null): Promise<void> {
    await this.pool.query(
      `UPDATE jobs
       SET state = $2::jsonb,
           group_id = COALESCE($3, group_id),
           lease_until = NOW() + INTERVAL '5 seconds',
           updated_at = NOW()
       WHERE id = $1`,
      [jobId, JSON.stringify(state), groupId ?? null],
    );
  }

  private async waitForMemberJoined(
    groupId: string,
    gatewayGroupId: string,
    platformUserId: string,
  ): Promise<boolean> {
    const existing = await this.pool.query(
      'SELECT 1 FROM group_members WHERE group_id = $1 AND platform_user_id = $2',
      [groupId, platformUserId],
    );
    if (existing.rowCount && existing.rowCount > 0) {
      return true;
    }

    return new Promise<boolean>((resolve) => {
      let settled = false;
      const done = (ok: boolean) => {
        if (settled) return;
        settled = true;
        clearTimeout(timeout);
        clearInterval(poller);
        unsubscribe();
        resolve(ok);
      };

      const unsubscribe = this.sseConsumer.onMemberJoined((info) => {
        if (info.gatewayGroupId === gatewayGroupId && info.platformUserId === platformUserId) {
          done(true);
        }
      });

      const poller = setInterval(async () => {
        try {
          const res = await this.pool.query(
            'SELECT 1 FROM group_members WHERE group_id = $1 AND platform_user_id = $2',
            [groupId, platformUserId],
          );
          if (res.rowCount && res.rowCount > 0) {
            done(true);
          }
        } catch {
          // Ignore transient poll errors
        }
      }, 100);

      const timeout = setTimeout(() => done(false), this.joinTimeoutMs);
    });
  }

  private async executeCreateGroupJob(
    jobId: string,
    creatorAccountId: string,
    memberAccountIds: string[],
    accMap: Map<string, { id: string; status: string; platform_user_id: string | null }>,
    initialState: CreateGroupJobState,
  ): Promise<void> {
    const errors: JobErrorItem[] = [];
    const state: CreateGroupJobState = {
      ...initialState,
      joinedAccountIds: [...(initialState.joinedAccountIds ?? [])],
    };

    const finishJob = async () => {
      const status: JobStatus = errors.length > 0 ? 'failed' : 'finished';
      await this.pool.query(
        `UPDATE jobs
         SET status = $2,
             errors = $3::jsonb,
             state = $4::jsonb,
             group_id = COALESCE($5, group_id),
             lease_owner = NULL,
             lease_until = NULL,
             updated_at = NOW()
         WHERE id = $1`,
        [jobId, status, JSON.stringify(errors), JSON.stringify(state), state.groupId ?? null],
      );
    };

    try {
      // Step 1: Create group on gateway (pass jobId as idempotencyKey so crash recovery before
      // local commit reuses the same gateway group instead of creating a duplicate), then commit
      // groups + group_members + jobs.state atomically in a single DB transaction.
      if (!state.groupId || !state.gatewayGroupId) {
        try {
          const created = await this.gateway.createGroup(creatorAccountId, jobId);
          const gatewayGroupId = created.groupId;
          const creatorPlatformId = accMap.get(creatorAccountId)?.platform_user_id;
          if (!creatorPlatformId) {
            throw new Error('Creator platform_user_id missing');
          }

          const persistedGroupId = await withTransaction(this.pool, async (client) => {
            const candidateGroupId = `grp_${randomUUID()}`;
            const ins = await client.query<{ id: string }>(
              `INSERT INTO groups (id, gateway_group_id, status, creator_account_id, agent_enabled, auto_kick_enabled)
               VALUES ($1, $2, 'active', $3, FALSE, FALSE)
               ON CONFLICT (gateway_group_id) DO NOTHING
               RETURNING id`,
              [candidateGroupId, gatewayGroupId, creatorAccountId],
            );

            let resolvedGroupId = ins.rows[0]?.id;
            if (!resolvedGroupId) {
              const existing = await client.query<{ id: string }>(
                'SELECT id FROM groups WHERE gateway_group_id = $1',
                [gatewayGroupId],
              );
              resolvedGroupId = existing.rows[0]?.id;
            }
            if (!resolvedGroupId) {
              throw new Error(`Failed to persist group for gatewayGroupId ${gatewayGroupId}`);
            }

            await client.query(
              `INSERT INTO group_members (group_id, platform_user_id, account_id, role)
               VALUES ($1, $2, $3, 'creator')
               ON CONFLICT (group_id, platform_user_id) DO NOTHING`,
              [resolvedGroupId, creatorPlatformId, creatorAccountId],
            );

            const nextState: CreateGroupJobState = {
              ...state,
              groupId: resolvedGroupId,
              gatewayGroupId,
            };
            await client.query(
              `UPDATE jobs
               SET state = $2::jsonb,
                   group_id = COALESCE($3, group_id),
                   lease_until = NOW() + INTERVAL '5 seconds',
                   updated_at = NOW()
               WHERE id = $1`,
              [jobId, JSON.stringify(nextState), resolvedGroupId],
            );
            return resolvedGroupId;
          });

          state.gatewayGroupId = gatewayGroupId;
          state.groupId = persistedGroupId;
        } catch (err) {
          const code = err instanceof GatewayError ? err.code : 'CREATE_FAILED';
          errors.push({ step: 'create', code });
          await finishJob();
          return;
        }
      }

      const groupId = state.groupId!;
      const gatewayGroupId = state.gatewayGroupId!;

      // Step 2: Request invite link (if not already persisted in state)
      if (!state.inviteLink) {
        try {
          const inv = await this.gateway.createInvite(gatewayGroupId);
          state.inviteLink = inv.inviteLink;
          state.readyAfterMs = inv.readyAfterMs;
          await this.saveJobState(jobId, state, groupId);
          if (inv.readyAfterMs > 0) {
            await sleep(inv.readyAfterMs);
          }
        } catch (err) {
          const code = err instanceof GatewayError ? err.code : 'INVITE_FAILED';
          errors.push({ step: 'invite', code });
          await finishJob();
          return;
        }
      }

      // Step 3: Join all members (skip already-joined on resume)
      const joinedAccountIds = new Set<string>(state.joinedAccountIds ?? []);
      for (const memberId of memberAccountIds) {
        if (joinedAccountIds.has(memberId)) {
          continue;
        }
        const memberPlatformId = accMap.get(memberId)?.platform_user_id;
        if (!memberPlatformId) {
          errors.push({ step: `join:${memberId}`, code: 'ACCOUNT_NOT_ONLINE' });
          continue;
        }

        let expiredRetried = false;
        let notReadyRetries = 0;
        let joinedOk = false;

        while (true) {
          try {
            await this.gateway.joinGroup(gatewayGroupId, {
              accountId: memberId,
              inviteLink: state.inviteLink!,
            });
            const arrived = await this.waitForMemberJoined(
              groupId,
              gatewayGroupId,
              memberPlatformId,
            );
            if (!arrived) {
              errors.push({ step: `join:${memberId}`, code: 'JOIN_TIMEOUT' });
            } else {
              joinedOk = true;
            }
            break;
          } catch (err) {
            if (err instanceof GatewayError) {
              if (err.code === 'ALREADY_MEMBER') {
                await this.pool.query(
                  `INSERT INTO group_members (group_id, platform_user_id, account_id, role)
                   VALUES ($1, $2, $3, 'member')
                   ON CONFLICT (group_id, platform_user_id) DO NOTHING`,
                  [groupId, memberPlatformId, memberId],
                );
                joinedOk = true;
                break;
              }
              if (err.code === 'INVITE_NOT_READY' && notReadyRetries < 3) {
                notReadyRetries += 1;
                await sleep(Math.max(state.readyAfterMs ?? 0, 100));
                continue;
              }
              if (err.code === 'INVITE_EXPIRED' && !expiredRetried) {
                expiredRetried = true;
                try {
                  const fresh = await this.gateway.createInvite(gatewayGroupId);
                  state.inviteLink = fresh.inviteLink;
                  state.readyAfterMs = fresh.readyAfterMs;
                  await this.saveJobState(jobId, state, groupId);
                  if (fresh.readyAfterMs > 0) {
                    await sleep(fresh.readyAfterMs);
                  }
                  continue;
                } catch (invErr) {
                  const invCode = invErr instanceof GatewayError ? invErr.code : 'INVITE_FAILED';
                  errors.push({ step: 'invite', code: invCode });
                  break;
                }
              }
              errors.push({ step: `join:${memberId}`, code: err.code });
              break;
            }
            errors.push({ step: `join:${memberId}`, code: 'JOIN_FAILED' });
            break;
          }
        }

        if (joinedOk) {
          joinedAccountIds.add(memberId);
          state.joinedAccountIds = Array.from(joinedAccountIds);
          await this.saveJobState(jobId, state, groupId);
        }
      }

      // Step 4: Promote memberAccountIds[0] to admin (at most 2 calls total per A2)
      const adminCandidateId = memberAccountIds[0];
      if (!state.promoted && joinedAccountIds.has(adminCandidateId)) {
        let promoteCalls = 0;
        let promoted = false;
        while (promoteCalls < 2) {
          promoteCalls += 1;
          try {
            await this.gateway.promoteMember(gatewayGroupId, {
              byAccountId: creatorAccountId,
              accountId: adminCandidateId,
            });
            promoted = true;
            break;
          } catch (err) {
            if (err instanceof GatewayError && err.code === 'NOT_MEMBER_YET' && promoteCalls < 2) {
              await sleep(200);
              continue;
            }
            const code = err instanceof GatewayError ? err.code : 'PROMOTE_FAILED';
            errors.push({ step: 'promote', code });
            break;
          }
        }

        if (promoted) {
          state.promoted = true;
          await this.pool.query(
            `UPDATE group_members
             SET role = 'admin'
             WHERE group_id = $1 AND account_id = $2`,
            [groupId, adminCandidateId],
          );
          await this.saveJobState(jobId, state, groupId);
        }
      }

      await finishJob();
    } catch {
      errors.push({ step: 'create', code: 'INTERNAL_ERROR' });
      await finishJob();
    }
  }

  async startLeaveAllJob(groupId: string): Promise<{ jobId: string }> {
    const groupRes = await this.pool.query<GroupRow>(
      `SELECT id, gateway_group_id, status, creator_account_id, agent_enabled, auto_kick_enabled
       FROM groups
       WHERE id = $1`,
      [groupId],
    );
    const group = groupRes.rows[0];
    if (!group) {
      throw Errors.notFound('GROUP_NOT_FOUND', `Group ${groupId} not found`);
    }

    const jobId = `job_${randomUUID()}`;
    try {
      await this.pool.query(
        `INSERT INTO jobs (id, type, status, payload, state, errors, group_id, lease_owner, lease_until)
         VALUES ($1, 'leave_all', 'running', $2::jsonb, '{}'::jsonb, '[]'::jsonb, $3, $4, NOW() + INTERVAL '5 seconds')`,
        [jobId, JSON.stringify({ groupId }), groupId, this.instanceId],
      );
    } catch (err) {
      // F11: Group-level mutual exclusion on concurrent leave-all jobs
      const pgCode = (err as { code?: string })?.code;
      if (pgCode === '23505') {
        throw Errors.conflict(
          'LEAVE_ALREADY_RUNNING',
          `A leave-all job is already running for group ${groupId}`,
        );
      }
      throw err;
    }

    const task = this.executeLeaveAllJob(jobId, group);
    this.trackJob(jobId, task);

    return { jobId };
  }

  /**
   * F11: Strict bidirectional reconciliation between gateway members and DB `group_members`.
   * Throws if gateway cannot be queried (e.g., 503) so the job cannot falsely succeed.
   */
  private async reconcileMembersWithGateway(
    groupId: string,
    gatewayGroupId: string,
  ): Promise<Array<{ platformUserId: string }>> {
    const gwMembers = await this.gateway.getGroupMembers(gatewayGroupId);
    const gwSet = new Set(gwMembers.map((m) => m.platformUserId));

    const dbMembers = await this.pool.query<{ platform_user_id: string }>(
      'SELECT platform_user_id FROM group_members WHERE group_id = $1',
      [groupId],
    );
    const dbSet = new Set(dbMembers.rows.map((r) => r.platform_user_id));

    // Delete DB members no longer in gateway
    for (const platformUserId of dbSet) {
      if (!gwSet.has(platformUserId)) {
        await this.pool.query(
          'DELETE FROM group_members WHERE group_id = $1 AND platform_user_id = $2',
          [groupId, platformUserId],
        );
      }
    }

    // Insert gateway members missing from DB
    for (const platformUserId of gwSet) {
      if (!dbSet.has(platformUserId)) {
        const accRes = await this.pool.query<{ id: string }>(
          'SELECT id FROM accounts WHERE platform_user_id = $1',
          [platformUserId],
        );
        await this.pool.query(
          `INSERT INTO group_members (group_id, platform_user_id, account_id, role)
           VALUES ($1, $2, $3, 'member')
           ON CONFLICT (group_id, platform_user_id) DO NOTHING`,
          [groupId, platformUserId, accRes.rows[0]?.id ?? null],
        );
      }
    }

    return gwMembers;
  }

  private async executeLeaveAllJob(jobId: string, group: GroupRow): Promise<void> {
    const errors: JobErrorItem[] = [];

    try {
      const membersRes = await this.pool.query<{
        account_id: string;
        platform_user_id: string;
        role: GroupMemberRole;
      }>(
        `SELECT account_id, platform_user_id, role
         FROM group_members
         WHERE group_id = $1 AND account_id IS NOT NULL
         ORDER BY account_id ASC`,
        [group.id],
      );

      const nonCreators = membersRes.rows.filter((m) => m.account_id !== group.creator_account_id);
      const creator = membersRes.rows.find((m) => m.account_id === group.creator_account_id);

      // 1. Leave all non-creator service accounts first
      for (const member of nonCreators) {
        try {
          await this.gateway.leaveGroup(group.gateway_group_id, member.account_id);
          await this.pool.query(
            'DELETE FROM group_members WHERE group_id = $1 AND platform_user_id = $2',
            [group.id, member.platform_user_id],
          );
        } catch (err) {
          const code = err instanceof GatewayError ? err.code : 'LEAVE_FAILED';
          errors.push({ step: `leave:${member.account_id}`, code });
        }
      }

      // 2. Only leave creator if ALL non-creators left successfully (B2)
      if (errors.length === 0 && creator) {
        try {
          await this.gateway.leaveGroup(group.gateway_group_id, creator.account_id);
          await this.pool.query(
            'DELETE FROM group_members WHERE group_id = $1 AND platform_user_id = $2',
            [group.id, creator.platform_user_id],
          );
        } catch (err) {
          const code = err instanceof GatewayError ? err.code : 'LEAVE_FAILED';
          errors.push({ step: `leave:${creator.account_id}`, code });
        }
      }

      // 3. F11: Bidirectional reconciliation with gateway — fail job if gateway cannot be verified
      let verifiedConsistent = false;
      try {
        await this.reconcileMembersWithGateway(group.id, group.gateway_group_id);
        verifiedConsistent = true;
      } catch (err) {
        const code = err instanceof GatewayError ? err.code : 'RECONCILE_FAILED';
        errors.push({ step: `leave:${group.creator_account_id}`, code });
      }

      if (errors.length === 0 && verifiedConsistent) {
        await withTransaction(this.pool, async (client) => {
          await client.query(
            "UPDATE groups SET status = 'left', updated_at = NOW() WHERE id = $1",
            [group.id],
          );
          await client.query(
            `UPDATE messages
             SET delivery_status = 'cancelled', fail_code = 'GROUP_UNREACHABLE', updated_at = NOW()
             WHERE group_id = $1 AND delivery_status = 'queued'`,
            [group.id],
          );
        });
      }

      const status: JobStatus = errors.length > 0 ? 'failed' : 'finished';
      await this.pool.query(
        `UPDATE jobs
         SET status = $2, errors = $3::jsonb, lease_owner = NULL, lease_until = NULL, updated_at = NOW()
         WHERE id = $1`,
        [jobId, status, JSON.stringify(errors)],
      );
    } catch {
      errors.push({ step: `leave:${group.creator_account_id}`, code: 'INTERNAL_ERROR' });
      await this.pool.query(
        `UPDATE jobs
         SET status = 'failed', errors = $2::jsonb, lease_owner = NULL, lease_until = NULL, updated_at = NOW()
         WHERE id = $1`,
        [jobId, JSON.stringify(errors)],
      );
    }
  }
}
