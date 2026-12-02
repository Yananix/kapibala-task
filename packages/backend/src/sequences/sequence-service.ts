import { randomUUID } from 'node:crypto';
import type { SequenceRunStatus, SequenceStepStatus, WsEventFrame } from '@kapibala/shared';
import type pg from 'pg';
import { withTransaction } from '../db/pool.js';
import { Errors } from '../errors.js';
import { recordEvent, type EventBus } from '../events/event-bus.js';
import type { MessageService } from '../messages/message-service.js';

export interface SequenceStepDef {
  index: number;
  accountRole: 'admin' | 'member';
  text: string;
  delaySeconds: number;
}

export interface SequenceDto {
  id: string;
  name: string;
  steps: SequenceStepDef[];
  vars: Record<string, string>;
  stepVars: Record<string, Record<string, string>>;
}

export interface SequenceRunStepDto {
  index: number;
  status: SequenceStepStatus;
  scheduledAt: string | null;
  sentAt: string | null;
  clientMsgId: string | null;
  resolvedVars: Record<string, string>;
  varSources: Record<string, string>;
}

export interface SequenceRunDto {
  id: string;
  status: SequenceRunStatus;
  currentStepIndex: number;
  steps: SequenceRunStepDto[];
}

interface ResolvedStep {
  index: number;
  accountRole: 'admin' | 'member';
  textTemplate: string;
  renderedText: string;
  delaySeconds: number;
  resolvedVars: Record<string, string>;
  varSources: Record<string, string>;
}

const PLACEHOLDER_REGEX = /\{([A-Za-z0-9_]+)\}/g;

export function resolveSequenceSteps(
  steps: SequenceStepDef[],
  vars: Record<string, string>,
  stepVars: Record<string, Record<string, string>>,
): ResolvedStep[] {
  const ordered = [...steps].sort((a, b) => a.index - b.index);
  const currentValues = new Map<string, string>();
  const currentSources = new Map<string, string>();

  // B1: empty string "" in vars is treated as NOT provided
  for (const [key, val] of Object.entries(vars)) {
    if (typeof val === 'string' && val !== '') {
      currentValues.set(key, val);
      currentSources.set(key, 'default');
    }
  }

  const resolved: ResolvedStep[] = [];
  for (const step of ordered) {
    const overrides = Object.prototype.hasOwnProperty.call(stepVars, String(step.index))
      ? stepVars[String(step.index)]
      : undefined;
    // B1: empty string "" in stepVars means do not change for this step
    if (overrides && typeof overrides === 'object') {
      for (const [key, val] of Object.entries(overrides)) {
        if (typeof val === 'string' && val !== '') {
          currentValues.set(key, val);
          currentSources.set(key, `step:${step.index}`);
        }
      }
    }

    const keys = new Set<string>();
    for (const match of step.text.matchAll(PLACEHOLDER_REGEX)) {
      if (match[1]) keys.add(match[1]);
    }

    const stepResolvedVars: Record<string, string> = {};
    const stepVarSources: Record<string, string> = {};

    for (const key of keys) {
      const value = currentValues.get(key);
      if (value === undefined || value === '') {
        throw Errors.unprocessable(
          'UNRESOLVED_PLACEHOLDER',
          `Unresolved placeholder "{${key}}" at step ${step.index}`,
          { stepIndex: step.index, key },
        );
      }
      stepResolvedVars[key] = value;
      stepVarSources[key] = currentSources.get(key) ?? 'default';
    }

    const renderedText = step.text.replace(PLACEHOLDER_REGEX, (_full, key: string) => {
      return Object.prototype.hasOwnProperty.call(stepResolvedVars, key) ? stepResolvedVars[key] : '';
    });

    resolved.push({
      index: step.index,
      accountRole: step.accountRole,
      textTemplate: step.text,
      renderedText,
      delaySeconds: step.delaySeconds,
      resolvedVars: stepResolvedVars,
      varSources: stepVarSources,
    });
  }

  return resolved;
}

export class SequenceService {
  private readonly pool: pg.Pool;
  private readonly messageService: MessageService;
  private readonly eventBus: EventBus;
  private schedulerTimer: NodeJS.Timeout | null = null;
  private ticking = false;
  private recovering = false;

  constructor(options: {
    pool: pg.Pool;
    messageService: MessageService;
    eventBus: EventBus;
  }) {
    this.pool = options.pool;
    this.messageService = options.messageService;
    this.eventBus = options.eventBus;
  }

  async createSequence(params: {
    name: string;
    steps: SequenceStepDef[];
    vars?: Record<string, string>;
    stepVars?: Record<string, Record<string, string>>;
  }): Promise<{ id: string }> {
    const name = params.name.trim();
    if (!name) {
      throw Errors.validation('Sequence name must not be empty');
    }

    const ordered = [...params.steps].sort((a, b) => a.index - b.index);
    const seen = new Set<number>();
    for (const s of ordered) {
      if (seen.has(s.index)) {
        throw Errors.validation(`Duplicate step index ${s.index}`);
      }
      seen.add(s.index);
    }

    const vars = params.vars ?? {};
    const stepVars = params.stepVars ?? {};

    const id = `seq_${randomUUID()}`;
    try {
      await this.pool.query(
        'INSERT INTO sequences (id, name, steps, vars, step_vars) VALUES ($1, $2, $3::jsonb, $4::jsonb, $5::jsonb)',
        [id, name, JSON.stringify(ordered), JSON.stringify(vars), JSON.stringify(stepVars)],
      );
    } catch (err) {
      const pgCode = (err as { code?: string })?.code;
      if (pgCode === '23505') {
        throw Errors.conflict('SEQUENCE_NAME_EXISTS', `Sequence "${name}" already exists`);
      }
      throw err;
    }
    return { id };
  }

  async listSequences(): Promise<SequenceDto[]> {
    const res = await this.pool.query<{
      id: string;
      name: string;
      steps: SequenceStepDef[];
      vars: Record<string, string>;
      step_vars: Record<string, Record<string, string>>;
    }>(
      'SELECT id, name, steps, vars, step_vars FROM sequences ORDER BY created_at DESC',
    );
    return res.rows.map((r) => ({
      id: r.id,
      name: r.name,
      steps: r.steps,
      vars: r.vars ?? {},
      stepVars: r.step_vars ?? {},
    }));
  }

  async startSequenceRun(params: {
    groupId: string;
    sequenceId: string;
    vars?: Record<string, string>;
    stepVars?: Record<string, Record<string, string>>;
  }): Promise<{ runId: string }> {
    const { groupId, sequenceId, vars = {}, stepVars = {} } = params;

    const [groupRes, seqRes] = await Promise.all([
      this.pool.query<{ id: string; status: string }>('SELECT id, status FROM groups WHERE id = $1', [
        groupId,
      ]),
      this.pool.query<{ id: string; steps: SequenceStepDef[] }>(
        'SELECT id, steps FROM sequences WHERE id = $1',
        [sequenceId],
      ),
    ]);

    const group = groupRes.rows[0];
    if (!group) {
      throw Errors.notFound('GROUP_NOT_FOUND', `Group ${groupId} not found`);
    }
    if (group.status !== 'active') {
      throw Errors.conflict('GROUP_UNREACHABLE', `Group ${groupId} is ${group.status}`);
    }

    const seq = seqRes.rows[0];
    if (!seq) {
      throw Errors.notFound('SEQUENCE_NOT_FOUND', `Sequence ${sequenceId} not found`);
    }

    const resolvedSteps = resolveSequenceSteps(seq.steps, vars, stepVars);
    const runId = `srun_${randomUUID()}`;
    const firstStep = resolvedSteps[0];

    let ev: WsEventFrame;
    try {
      ev = await withTransaction(this.pool, async (client) => {
        await client.query(
          `INSERT INTO sequence_runs (id, group_id, sequence_id, status, current_step_index, vars, step_vars)
           VALUES ($1, $2, $3, 'running', $4, $5::jsonb, $6::jsonb)`,
          [runId, groupId, sequenceId, firstStep.index, JSON.stringify(vars), JSON.stringify(stepVars)],
        );

        for (let i = 0; i < resolvedSteps.length; i++) {
          const st = resolvedSteps[i];
          if (i === 0) {
            await client.query(
              `INSERT INTO sequence_run_steps (
                 run_id, step_index, account_role, text_template, rendered_text,
                 delay_seconds, status, scheduled_at, resolved_vars, var_sources
               )
               VALUES (
                 $1, $2, $3, $4, $5, $6, 'pending',
                 NOW() + make_interval(secs => $9::double precision),
                 $7::jsonb, $8::jsonb
               )`,
              [
                runId,
                st.index,
                st.accountRole,
                st.textTemplate,
                st.renderedText,
                st.delaySeconds,
                JSON.stringify(st.resolvedVars),
                JSON.stringify(st.varSources),
                st.delaySeconds,
              ],
            );
          } else {
            await client.query(
              `INSERT INTO sequence_run_steps (
                 run_id, step_index, account_role, text_template, rendered_text,
                 delay_seconds, status, scheduled_at, resolved_vars, var_sources
               )
               VALUES ($1, $2, $3, $4, $5, $6, 'pending', NULL, $7::jsonb, $8::jsonb)`,
              [
                runId,
                st.index,
                st.accountRole,
                st.textTemplate,
                st.renderedText,
                st.delaySeconds,
                JSON.stringify(st.resolvedVars),
                JSON.stringify(st.varSources),
              ],
            );
          }
        }

        return recordEvent(client, 'sequence_run', {
          runId,
          groupId,
          status: 'running',
          currentStepIndex: firstStep.index,
        });
      });
    } catch (err) {
      const pgCode = (err as { code?: string })?.code;
      if (pgCode === '23505') {
        throw Errors.conflict(
          'SEQUENCE_ALREADY_RUNNING',
          `A sequence run is already active for group ${groupId}`,
        );
      }
      throw err;
    }

    this.eventBus.publish(ev);
    void this.tick().catch(() => {});
    return { runId };
  }

  async getSequenceRun(runId: string): Promise<SequenceRunDto> {
    const runRes = await this.pool.query<{
      id: string;
      status: SequenceRunStatus;
      current_step_index: number;
    }>('SELECT id, status, current_step_index FROM sequence_runs WHERE id = $1', [runId]);
    const run = runRes.rows[0];
    if (!run) {
      throw Errors.notFound('SEQUENCE_RUN_NOT_FOUND', `Sequence run ${runId} not found`);
    }

    const stepsRes = await this.pool.query<{
      step_index: number;
      status: SequenceStepStatus;
      scheduled_at: Date | null;
      sent_at: Date | null;
      client_msg_id: string | null;
      resolved_vars: Record<string, string>;
      var_sources: Record<string, string>;
    }>(
      `SELECT step_index, status, scheduled_at, sent_at, client_msg_id, resolved_vars, var_sources
       FROM sequence_run_steps
       WHERE run_id = $1
       ORDER BY step_index ASC`,
      [runId],
    );

    return {
      id: run.id,
      status: run.status,
      currentStepIndex: run.current_step_index,
      steps: stepsRes.rows.map((s) => ({
        index: s.step_index,
        status: s.status,
        scheduledAt: s.scheduled_at ? s.scheduled_at.toISOString() : null,
        sentAt: s.sent_at ? s.sent_at.toISOString() : null,
        clientMsgId: s.client_msg_id,
        resolvedVars: s.resolved_vars ?? {},
        varSources: s.var_sources ?? {},
      })),
    };
  }

  /**
   * B1 restart recovery: reschedule ONLY the earliest overdue pending step (without client_msg_id)
   * to NOW() + step.delaySeconds, and clear scheduled_at on all subsequent pending steps.
   */
  async recoverAfterRestart(): Promise<void> {
    const runningRuns = await this.pool.query<{ id: string }>(
      "SELECT id FROM sequence_runs WHERE status = 'running'",
    );

    for (const run of runningRuns.rows) {
      await withTransaction(this.pool, async (client) => {
        const overdue = await client.query<{ id: string; step_index: number; delay_seconds: number }>(
          `SELECT id, step_index, delay_seconds
           FROM sequence_run_steps
           WHERE run_id = $1
             AND status = 'pending'
             AND client_msg_id IS NULL
             AND scheduled_at IS NOT NULL
             AND scheduled_at <= NOW()
           ORDER BY step_index ASC
           LIMIT 1
           FOR UPDATE`,
          [run.id],
        );

        const earliest = overdue.rows[0];
        if (!earliest) return;

        await client.query(
          `UPDATE sequence_run_steps
           SET scheduled_at = NOW() + make_interval(secs => $2::double precision),
               updated_at = NOW()
           WHERE id = $1`,
          [earliest.id, earliest.delay_seconds],
        );

        await client.query(
          `UPDATE sequence_run_steps
           SET scheduled_at = NULL, updated_at = NOW()
           WHERE run_id = $1 AND step_index > $2 AND status = 'pending'`,
          [run.id, earliest.step_index],
        );
      });
    }
  }

  private async pickAccountForStep(
    groupId: string,
    accountRole: 'admin' | 'member',
  ): Promise<{ kind: 'online'; accountId: string } | { kind: 'wait_rate_limited' } | { kind: 'none' }> {
    const roles = accountRole === 'admin' ? ['admin', 'creator'] : ['member'];
    const res = await this.pool.query<{
      account_id: string;
      role: string;
      status: string;
    }>(
      `SELECT gm.account_id, gm.role, a.status
       FROM group_members gm
       JOIN accounts a ON a.id = gm.account_id
       WHERE gm.group_id = $1
         AND gm.account_id IS NOT NULL
         AND gm.role = ANY($2::text[])
         AND a.status IN ('online', 'rate_limited')
       ORDER BY
         CASE WHEN gm.role = 'admin' THEN 0 WHEN gm.role = 'creator' THEN 1 ELSE 2 END,
         gm.account_id ASC`,
      [groupId, roles],
    );

    const online = res.rows.find((r) => r.status === 'online');
    if (online) {
      return { kind: 'online', accountId: online.account_id };
    }
    if (res.rows.some((r) => r.status === 'rate_limited')) {
      return { kind: 'wait_rate_limited' };
    }
    return { kind: 'none' };
  }

  private async advanceRunInTx(
    client: pg.PoolClient,
    runId: string,
    groupId: string,
    completedStepIndex: number,
    anchorParam?: string,
  ): Promise<WsEventFrame> {
    const nextRes = await client.query<{ id: string; step_index: number; delay_seconds: number }>(
      `SELECT id, step_index, delay_seconds
       FROM sequence_run_steps
       WHERE run_id = $1 AND step_index > $2 AND status IN ('pending', 'accepted')
       ORDER BY step_index ASC
       LIMIT 1
       FOR UPDATE`,
      [runId, completedStepIndex],
    );

    const nextStep = nextRes.rows[0];
    if (!nextStep) {
      await client.query(
        `UPDATE sequence_runs SET status = 'finished', updated_at = NOW() WHERE id = $1 AND status = 'running'`,
        [runId],
      );
      return recordEvent(client, 'sequence_run', {
        runId,
        groupId,
        status: 'finished',
        currentStepIndex: completedStepIndex,
      });
    }

    if (anchorParam !== undefined) {
      await client.query(
        `UPDATE sequence_run_steps
         SET scheduled_at = GREATEST($2::timestamptz, NOW()) + make_interval(secs => $3::double precision),
             updated_at = NOW()
         WHERE id = $1 AND scheduled_at IS NULL`,
        [nextStep.id, anchorParam, nextStep.delay_seconds],
      );
    } else {
      await client.query(
        `UPDATE sequence_run_steps
         SET scheduled_at = NOW() + make_interval(secs => $2::double precision),
             updated_at = NOW()
         WHERE id = $1 AND scheduled_at IS NULL`,
        [nextStep.id, nextStep.delay_seconds],
      );
    }

    await client.query(
      `UPDATE sequence_runs SET current_step_index = $2, updated_at = NOW() WHERE id = $1 AND status = 'running'`,
      [runId, nextStep.step_index],
    );

    return recordEvent(client, 'sequence_run', {
      runId,
      groupId,
      status: 'running',
      currentStepIndex: nextStep.step_index,
    });
  }

  async tick(): Promise<void> {
    if (this.ticking || this.recovering) return;
    this.ticking = true;
    try {
      const runningRuns = await this.pool.query<{
        id: string;
        group_id: string;
        current_step_index: number;
        group_status: string;
      }>(
        `SELECT sr.id, sr.group_id, sr.current_step_index, g.status AS group_status
         FROM sequence_runs sr
         JOIN groups g ON g.id = sr.group_id
         WHERE sr.status = 'running'`,
      );

      for (const run of runningRuns.rows) {
        if (run.group_status !== 'active') {
          const ev = await withTransaction(this.pool, async (client) => {
            await client.query(
              `UPDATE sequence_runs SET status = 'stopped', updated_at = NOW() WHERE id = $1 AND status = 'running'`,
              [run.id],
            );
            return recordEvent(client, 'sequence_run', {
              runId: run.id,
              groupId: run.group_id,
              status: 'stopped',
              currentStepIndex: run.current_step_index,
            });
          });
          this.eventBus.publish(ev);
          continue;
        }

        const stepRes = await this.pool.query<{
          id: string;
          step_index: number;
          account_role: 'admin' | 'member';
          rendered_text: string;
          status: SequenceStepStatus;
          client_msg_id: string | null;
          is_due: boolean;
          sent_at: Date | null;
        }>(
          `SELECT id, step_index, account_role, rendered_text, status, client_msg_id, sent_at,
                  (scheduled_at IS NOT NULL AND scheduled_at <= NOW()) AS is_due
           FROM sequence_run_steps
           WHERE run_id = $1 AND step_index = $2`,
          [run.id, run.current_step_index],
        );

        const step = stepRes.rows[0];
        if (!step) continue;

        // F4 self-healing: if current step is already 'sent' or 'skipped' (e.g., interrupted before advancing), advance atomically!
        if (step.status === 'sent' || step.status === 'skipped') {
          const ev = await withTransaction(this.pool, (client) =>
            this.advanceRunInTx(
              client,
              run.id,
              run.group_id,
              step.step_index,
              step.sent_at ? step.sent_at.toISOString() : undefined,
            ),
          );
          this.eventBus.publish(ev);
          continue;
        }

        // F4: If step has a linked client_msg_id (either pending/queued or accepted), reconcile with messages table
        if (step.client_msg_id && (step.status === 'pending' || step.status === 'accepted')) {
          const msg = await this.messageService.getMessageByClientMsgId(step.client_msg_id);
          if (!msg) {
            // F4 self-healing: orphan step referencing a missing message row -> reset cleanly to pending
            await this.pool.query(
              `UPDATE sequence_run_steps
               SET status = 'pending', client_msg_id = NULL, account_id = NULL, updated_at = NOW()
               WHERE id = $1 AND status IN ('pending', 'accepted')`,
              [step.id],
            );
            continue;
          }

          if (msg.deliveryStatus === 'accepted' && step.status === 'pending') {
            // F4: Only mark step 'accepted' once gateway actually returned 202
            await this.pool.query(
              `UPDATE sequence_run_steps SET status = 'accepted', updated_at = NOW() WHERE id = $1 AND status = 'pending'`,
              [step.id],
            );
            continue;
          }

          if (msg.deliveryStatus === 'sent') {
            // F4: Mark step sent AND advance run in ONE atomic transaction
            const ev = await withTransaction(this.pool, async (client) => {
              await client.query(
                `UPDATE sequence_run_steps
                 SET status = 'sent', sent_at = $2::timestamptz, updated_at = NOW()
                 WHERE id = $1 AND status IN ('pending', 'accepted')`,
                [step.id, msg.sentAt],
              );
              return this.advanceRunInTx(client, run.id, run.group_id, step.step_index, msg.sentAt);
            });
            this.eventBus.publish(ev);
          } else if (msg.deliveryStatus === 'cancelled' && msg.failCode === 'ACCOUNT_TERMINAL') {
            const ev = await withTransaction(this.pool, async (client) => {
              await client.query(
                `UPDATE sequence_run_steps
                 SET status = 'skipped', sent_at = NOW(), updated_at = NOW()
                 WHERE id = $1 AND status IN ('pending', 'accepted')`,
                [step.id],
              );
              return this.advanceRunInTx(client, run.id, run.group_id, step.step_index);
            });
            this.eventBus.publish(ev);
          } else if (msg.deliveryStatus === 'failed' || msg.deliveryStatus === 'cancelled') {
            if (msg.failCode === 'GROUP_WRITE_FORBIDDEN' || msg.failCode === 'GROUP_UNREACHABLE') {
              await this.pool.query(
                `UPDATE sequence_runs SET status = 'stopped', updated_at = NOW() WHERE id = $1 AND status = 'running'`,
                [run.id],
              );
            } else {
              const ev = await withTransaction(this.pool, async (client) => {
                await client.query(
                  `UPDATE sequence_run_steps SET status = 'failed', updated_at = NOW() WHERE id = $1`,
                  [step.id],
                );
                await client.query(
                  `UPDATE sequence_runs SET status = 'failed', updated_at = NOW() WHERE id = $1 AND status = 'running'`,
                  [run.id],
                );
                return recordEvent(client, 'sequence_run', {
                  runId: run.id,
                  groupId: run.group_id,
                  status: 'failed',
                  currentStepIndex: step.step_index,
                });
              });
              this.eventBus.publish(ev);
            }
          }
          continue;
        }

        // If step is pending, has no client_msg_id yet, and is due: atomically enqueue message + link step!
        if (step.status === 'pending' && !step.client_msg_id && step.is_due) {
          const picked = await this.pickAccountForStep(run.group_id, step.account_role);
          if (picked.kind === 'wait_rate_limited') {
            continue;
          }
          if (picked.kind === 'none') {
            const ev = await withTransaction(this.pool, async (client) => {
              await client.query(
                `UPDATE sequence_run_steps
                 SET status = 'skipped', sent_at = NOW(), updated_at = NOW()
                 WHERE id = $1 AND status = 'pending' AND client_msg_id IS NULL`,
                [step.id],
              );
              return this.advanceRunInTx(client, run.id, run.group_id, step.step_index);
            });
            this.eventBus.publish(ev);
            continue;
          }

          const clientMsgId = randomUUID();
          try {
            // F4: Single atomic transaction links step <-> outbound message row
            const msgEv = await withTransaction(this.pool, async (client) => {
              const claimed = await client.query(
                `UPDATE sequence_run_steps
                 SET account_id = $2,
                     client_msg_id = $3,
                     updated_at = NOW()
                 WHERE id = $1 AND status = 'pending' AND client_msg_id IS NULL`,
                [step.id, picked.accountId, clientMsgId],
              );
              if (claimed.rowCount === 0) {
                return null;
              }
              const enq = await this.messageService.enqueueSendInTx(client, {
                groupId: run.group_id,
                accountId: picked.accountId,
                text: step.rendered_text,
                clientMsgId,
              });
              return enq.ev;
            });

            if (msgEv) {
              this.eventBus.publish(msgEv);
              this.messageService.triggerDispatch();
            }
          } catch {
            // Transaction rolled back cleanly; retry on next tick
          }
        }
      }
    } finally {
      this.ticking = false;
    }
  }

  startScheduler(intervalMs = 150): void {
    if (this.schedulerTimer) return;
    this.recovering = true;
    void this.recoverAfterRestart()
      .catch(() => {})
      .finally(() => {
        this.recovering = false;
        void this.tick().catch(() => {});
      });
    this.schedulerTimer = setInterval(() => {
      void this.tick().catch(() => {});
    }, intervalMs);
  }

  stopScheduler(): void {
    if (this.schedulerTimer) {
      clearInterval(this.schedulerTimer);
      this.schedulerTimer = null;
    }
  }
}
