import { randomUUID } from 'node:crypto';
import type { GroupMemberRole, GroupStatus, JobStatus } from '@kapibala/shared';
import type pg from 'pg';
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

function sleep(ms: number): Promise<void> {
  if (ms <= 0) return Promise.resolve();
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export class GroupService {
  private readonly pool: pg.Pool;
  private readonly gateway: GatewayClient;
  private readonly sseConsumer: GatewaySseConsumer;
  private readonly joinTimeoutMs: number;
  private readonly activeJobPromises = new Set<Promise<void>>();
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

  async waitForIdleJobs(): Promise<void> {
    await Promise.allSettled(Array.from(this.activeJobPromises));
  }

  private trackJob(promise: Promise<void>): void {
    this.activeJobPromises.add(promise);
    void promise.finally(() => {
      this.activeJobPromises.delete(promise);
    });
  }

  private async hydrateGroup(row: GroupRow): Promise<GroupDto> {
    const [membersRes, seqRes, activeAgentRunId] = await Promise.all([
      this.pool.query<{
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
  }): Promise<{ jobId: string }> {
    const { creatorAccountId, memberAccountIds } = params;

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
    await this.pool.query(
      `INSERT INTO jobs (id, type, status, payload, errors)
       VALUES ($1, 'create_group', 'running', $2::jsonb, '[]'::jsonb)`,
      [jobId, JSON.stringify({ creatorAccountId, memberAccountIds: uniqueMembers })],
    );

    const task = this.executeCreateGroupJob(jobId, creatorAccountId, uniqueMembers, accMap);
    this.trackJob(task);

    return { jobId };
  }

  private async waitForMemberJoined(
    groupId: string,
    gatewayGroupId: string,
    platformUserId: string,
  ): Promise<boolean> {
    // Check if already in group_members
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
  ): Promise<void> {
    const errors: JobErrorItem[] = [];
    let groupId: string | null = null;
    let gatewayGroupId: string | null = null;

    const finishJob = async () => {
      const status: JobStatus = errors.length > 0 ? 'failed' : 'finished';
      await this.pool.query(
        `UPDATE jobs
         SET status = $2, errors = $3::jsonb, group_id = COALESCE($4, group_id), updated_at = NOW()
         WHERE id = $1`,
        [jobId, status, JSON.stringify(errors), groupId],
      );
    };

    try {
      // Step 1: Create group on gateway
      try {
        const created = await this.gateway.createGroup(creatorAccountId);
        gatewayGroupId = created.groupId;
        groupId = `grp_${randomUUID()}`;
        const creatorPlatformId = accMap.get(creatorAccountId)!.platform_user_id!;

        await this.pool.query(
          `INSERT INTO groups (id, gateway_group_id, status, creator_account_id, agent_enabled, auto_kick_enabled)
           VALUES ($1, $2, 'active', $3, FALSE, FALSE)`,
          [groupId, gatewayGroupId, creatorAccountId],
        );
        await this.pool.query(
          `INSERT INTO group_members (group_id, platform_user_id, account_id, role)
           VALUES ($1, $2, $3, 'creator')
           ON CONFLICT (group_id, platform_user_id) DO NOTHING`,
          [groupId, creatorPlatformId, creatorAccountId],
        );
        await this.pool.query(
          'UPDATE jobs SET group_id = $2, updated_at = NOW() WHERE id = $1',
          [jobId, groupId],
        );
      } catch (err) {
        const code = err instanceof GatewayError ? err.code : 'CREATE_FAILED';
        errors.push({ step: 'create', code });
        await finishJob();
        return;
      }

      // Step 2: Request invite link
      let inviteLink: string;
      let readyAfterMs: number;
      try {
        const inv = await this.gateway.createInvite(gatewayGroupId);
        inviteLink = inv.inviteLink;
        readyAfterMs = inv.readyAfterMs;
        if (readyAfterMs > 0) {
          await sleep(readyAfterMs);
        }
      } catch (err) {
        const code = err instanceof GatewayError ? err.code : 'INVITE_FAILED';
        errors.push({ step: 'invite', code });
        await finishJob();
        return;
      }

      // Step 3: Join all members
      const joinedAccountIds = new Set<string>();
      for (const memberId of memberAccountIds) {
        const memberPlatformId = accMap.get(memberId)!.platform_user_id!;
        let expiredRetried = false;
        let notReadyRetries = 0;
        let joinedOk = false;

        while (true) {
          try {
            await this.gateway.joinGroup(gatewayGroupId, { accountId: memberId, inviteLink });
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
                // B2: ALREADY_MEMBER -> treat as success and ensure DB has member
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
                await sleep(Math.max(readyAfterMs, 100));
                continue;
              }
              if (err.code === 'INVITE_EXPIRED' && !expiredRetried) {
                expiredRetried = true;
                try {
                  const fresh = await this.gateway.createInvite(gatewayGroupId);
                  inviteLink = fresh.inviteLink;
                  readyAfterMs = fresh.readyAfterMs;
                  if (readyAfterMs > 0) {
                    await sleep(readyAfterMs);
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
        }
      }

      // Step 4: Promote memberAccountIds[0] to admin (at most 2 calls total per A2)
      const adminCandidateId = memberAccountIds[0];
      if (joinedAccountIds.has(adminCandidateId)) {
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
          await this.pool.query(
            `UPDATE group_members
             SET role = 'admin'
             WHERE group_id = $1 AND account_id = $2`,
            [groupId, adminCandidateId],
          );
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
    await this.pool.query(
      `INSERT INTO jobs (id, type, status, payload, errors, group_id)
       VALUES ($1, 'leave_all', 'running', $2::jsonb, '[]'::jsonb, $3)`,
      [jobId, JSON.stringify({ groupId }), groupId],
    );

    const task = this.executeLeaveAllJob(jobId, group);
    this.trackJob(task);

    return { jobId };
  }

  private async reconcileMembersWithGateway(groupId: string, gatewayGroupId: string): Promise<void> {
    try {
      const gwMembers = await this.gateway.getGroupMembers(gatewayGroupId);
      const gwSet = new Set(gwMembers.map((m) => m.platformUserId));
      const dbMembers = await this.pool.query<{ platform_user_id: string }>(
        'SELECT platform_user_id FROM group_members WHERE group_id = $1',
        [groupId],
      );
      for (const row of dbMembers.rows) {
        if (!gwSet.has(row.platform_user_id)) {
          await this.pool.query(
            'DELETE FROM group_members WHERE group_id = $1 AND platform_user_id = $2',
            [groupId, row.platform_user_id],
          );
        }
      }
    } catch {
      // Best-effort sync if gateway is temporarily unreachable
    }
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

      // 3. Ensure DB member list matches gateway
      await this.reconcileMembersWithGateway(group.id, group.gateway_group_id);

      if (errors.length === 0) {
        await this.pool.query("UPDATE groups SET status = 'left', updated_at = NOW() WHERE id = $1", [
          group.id,
        ]);
        await this.pool.query('DELETE FROM group_members WHERE group_id = $1', [group.id]);
      }

      const status: JobStatus = errors.length > 0 ? 'failed' : 'finished';
      await this.pool.query(
        `UPDATE jobs SET status = $2, errors = $3::jsonb, updated_at = NOW() WHERE id = $1`,
        [jobId, status, JSON.stringify(errors)],
      );
    } catch {
      errors.push({ step: `leave:${group.creator_account_id}`, code: 'INTERNAL_ERROR' });
      await this.pool.query(
        `UPDATE jobs SET status = 'failed', errors = $2::jsonb, updated_at = NOW() WHERE id = $1`,
        [jobId, JSON.stringify(errors)],
      );
    }
  }
}
