import { randomUUID } from 'node:crypto';
import type { ServerResponse } from 'node:http';
import Fastify, { type FastifyInstance } from 'fastify';
import { z } from 'zod';

export type GatewayEventType =
  | 'message'
  | 'message_sent'
  | 'message_failed'
  | 'member_joined'
  | 'member_left'
  | 'account_status';

export interface StoredGatewayEvent {
  eventId: number;
  type: GatewayEventType;
  data: Record<string, unknown>;
}

export interface SendFaultConfig {
  accountId?: string;
  groupId?: string;
  mode:
    | 'rate_limit'
    | 'timeout_land'
    | 'timeout_drop'
    | 'async_fail'
    | 'suspended'
    | 'session_expired'
    | 'group_write_forbidden';
  retryAfterSeconds?: number;
  landAfterMs?: number;
  asyncFailCode?: 'GROUP_WRITE_FORBIDDEN' | 'ACCOUNT_SUSPENDED';
}

export interface GatewayFaultConfig {
  serviceUnavailable: boolean;
  duplicateEvents: boolean;
  inviteReadyAfterMs: number;
  joinDelayMs: number;
  sendAckDelayMs: number;
  sendEventDelayMs: number;
  kickDelayMs: number;
  dropJoinForAccounts: Set<string>;
  failLeaveForAccounts: Set<string>;
  nextSendFaults: SendFaultConfig[];
  nextInviteFaults: Array<'expire_immediately'>;
  nextKickFaults: Array<'timeout_land' | 'timeout_drop'>;
}

interface AccountRecord {
  accountId: string;
  platformUserId: string;
  connected: boolean;
  terminalStatus: null | 'suspended' | 'session_expired';
  rateLimitedUntilMs: number;
  rateLimitDurationSec: number;
}

interface InviteRecord {
  inviteLink: string;
  readyAtMs: number;
  expired: boolean;
}

interface GroupRecord {
  groupId: string;
  creatorAccountId: string;
  creatorPlatformUserId: string;
  members: Set<string>;
  promotedAccountIds: Set<string>;
  writeForbidden: boolean;
  invites: Map<string, InviteRecord>;
  messagesByClientId: Map<string, Array<{ msgId: string; sentAt: string }>>;
}

interface MediaRecord {
  contentType: string;
  data: Buffer;
  expiresAtMs: number | null;
}

export interface MockGatewayController {
  app: FastifyInstance;
  reset(): void;
  setFaults(partial: Partial<Omit<GatewayFaultConfig, 'dropJoinForAccounts' | 'failLeaveForAccounts'>> & {
    dropJoinForAccounts?: string[];
    failLeaveForAccounts?: string[];
  }): void;
  emitExternalMessage(params: {
    groupId: string;
    senderPlatformUserId: string;
    text: string;
    sentAt?: string;
    msgId?: string;
    mediaUrl?: string;
  }): StoredGatewayEvent;
  triggerAccountStatus(
    accountId: string,
    status: 'suspended' | 'session_expired',
    emitEvent?: boolean,
  ): void;
  setGroupWriteForbidden(groupId: string, forbidden: boolean): void;
  expireInvite(groupId: string, inviteLink?: string): void;
  addMedia(id: string, data: Buffer, contentType?: string, expiresAtMs?: number | null): void;
  disconnectAllSse(): void;
  getEvents(): StoredGatewayEvent[];
  getSentMessageCount(groupId: string): number;
  getGroupCount(): number;
}

function sleep(ms: number): Promise<void> {
  if (ms <= 0) return Promise.resolve();
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function defaultFaults(): GatewayFaultConfig {
  return {
    serviceUnavailable: false,
    duplicateEvents: false,
    inviteReadyAfterMs: 0,
    joinDelayMs: 60,
    sendAckDelayMs: 0,
    sendEventDelayMs: 40,
    kickDelayMs: 40,
    dropJoinForAccounts: new Set(),
    failLeaveForAccounts: new Set(),
    nextSendFaults: [],
    nextInviteFaults: [],
    nextKickFaults: [],
  };
}

export function createMockGateway(options?: { logger?: boolean }): MockGatewayController {
  const app = Fastify({ logger: options?.logger ?? false });

  const accounts = new Map<string, AccountRecord>();
  const groups = new Map<string, GroupRecord>();
  const groupsByIdempotencyKey = new Map<string, { creatorAccountId: string; groupId: string }>();
  const mediaStore = new Map<string, MediaRecord>();
  const events: StoredGatewayEvent[] = [];
  const sseClients = new Set<ServerResponse>();
  const activeTimers = new Set<NodeJS.Timeout>();
  let nextEventId = 1;
  let faults = defaultFaults();

  function scheduleTimer(fn: () => void, ms: number): void {
    const timer = setTimeout(() => {
      activeTimers.delete(timer);
      fn();
    }, ms);
    activeTimers.add(timer);
  }

  function clearAllTimers(): void {
    for (const timer of activeTimers) {
      clearTimeout(timer);
    }
    activeTimers.clear();
  }

  function getOrCreateAccount(accountId: string): AccountRecord {
    let acc = accounts.get(accountId);
    if (!acc) {
      acc = {
        accountId,
        platformUserId: `plat_${accountId}`,
        connected: false,
        terminalStatus: null,
        rateLimitedUntilMs: 0,
        rateLimitDurationSec: 0,
      };
      accounts.set(accountId, acc);
    }
    return acc;
  }

  function formatSseFrame(ev: StoredGatewayEvent): string {
    return `id: ${ev.eventId}\nevent: ${ev.type}\ndata: ${JSON.stringify(ev.data)}\n\n`;
  }

  function emitEvent(type: GatewayEventType, payload: Record<string, unknown>): StoredGatewayEvent {
    const eventId = nextEventId++;
    const stored: StoredGatewayEvent = {
      eventId,
      type,
      data: {
        ...payload,
        eventId,
        type,
      },
    };
    events.push(stored);

    const frame = formatSseFrame(stored);
    for (const res of sseClients) {
      if (!res.writableEnded) {
        res.write(frame);
        if (faults.duplicateEvents) {
          res.write(frame);
        }
      }
    }
    return stored;
  }

  function checkAccountAvailable(accountId: string): {
    ok: true;
    account: AccountRecord;
  } | {
    ok: false;
    status: number;
    code: string;
    message: string;
  } {
    const acc = getOrCreateAccount(accountId);
    if (acc.terminalStatus === 'suspended') {
      return { ok: false, status: 403, code: 'ACCOUNT_SUSPENDED', message: 'Account is suspended' };
    }
    if (acc.terminalStatus === 'session_expired') {
      return { ok: false, status: 401, code: 'SESSION_EXPIRED', message: 'Account session expired' };
    }
    if (!acc.connected) {
      return { ok: false, status: 409, code: 'ACCOUNT_OFFLINE', message: 'Account is offline' };
    }
    return { ok: true, account: acc };
  }

  function removeAccountFromAllGroups(account: AccountRecord): void {
    for (const group of groups.values()) {
      if (group.members.delete(account.platformUserId)) {
        emitEvent('member_left', {
          groupId: group.groupId,
          platformUserId: account.platformUserId,
        });
      }
    }
  }

  function triggerAccountStatus(
    accountId: string,
    status: 'suspended' | 'session_expired',
    shouldEmitEvent = true,
  ): void {
    const acc = getOrCreateAccount(accountId);
    acc.terminalStatus = status;
    acc.connected = false;
    removeAccountFromAllGroups(acc);
    if (shouldEmitEvent) {
      emitEvent('account_status', { accountId, status });
    }
  }

  function landMessage(group: GroupRecord, acc: AccountRecord, clientMsgId: string, text: string): void {
    const msgId = `msg_${randomUUID()}`;
    const sentAt = new Date().toISOString();
    const list = group.messagesByClientId.get(clientMsgId) ?? [];
    list.push({ msgId, sentAt });
    group.messagesByClientId.set(clientMsgId, list);

    emitEvent('message_sent', {
      groupId: group.groupId,
      clientMsgId,
      msgId,
      sentAt,
    });
    emitEvent('message', {
      groupId: group.groupId,
      msgId,
      senderPlatformUserId: acc.platformUserId,
      text,
      sentAt,
    });
  }

  function consumeSendFault(accountId: string, groupId: string): SendFaultConfig | undefined {
    const idx = faults.nextSendFaults.findIndex(
      (f) => (!f.accountId || f.accountId === accountId) && (!f.groupId || f.groupId === groupId),
    );
    if (idx === -1) return undefined;
    const [fault] = faults.nextSendFaults.splice(idx, 1);
    return fault;
  }

  // Global 503 check for non-control, non-SSE endpoints
  app.addHook('preHandler', async (request, reply) => {
    if (request.url.startsWith('/_control') || request.url.startsWith('/events')) {
      return;
    }
    if (faults.serviceUnavailable) {
      return reply.status(503).send({
        code: 'SERVICE_UNAVAILABLE',
        message: 'Gateway temporarily unavailable',
      });
    }
  });

  // Accounts
  app.post('/accounts/:accountId/connect', async (request, reply) => {
    const { accountId } = request.params as { accountId: string };
    const acc = getOrCreateAccount(accountId);
    if (acc.terminalStatus === 'suspended') {
      return reply.status(403).send({ code: 'ACCOUNT_SUSPENDED', message: 'Account is suspended' });
    }
    if (acc.terminalStatus === 'session_expired') {
      return reply.status(401).send({ code: 'SESSION_EXPIRED', message: 'Account session expired' });
    }
    acc.connected = true;
    return reply.status(200).send({ platformUserId: acc.platformUserId });
  });

  app.post('/accounts/:accountId/disconnect', async (request, reply) => {
    const { accountId } = request.params as { accountId: string };
    const acc = getOrCreateAccount(accountId);
    if (acc.terminalStatus === 'suspended') {
      return reply.status(403).send({ code: 'ACCOUNT_SUSPENDED', message: 'Account is suspended' });
    }
    if (acc.terminalStatus === 'session_expired') {
      return reply.status(401).send({ code: 'SESSION_EXPIRED', message: 'Account session expired' });
    }
    acc.connected = false;
    return reply.status(200).send({ ok: true });
  });

  // Groups
  app.post('/groups', async (request, reply) => {
    const body = z
      .object({
        creatorAccountId: z.string().min(1),
        idempotencyKey: z.string().trim().min(1).max(128).optional(),
      })
      .parse(request.body);
    const headerKey =
      typeof request.headers['idempotency-key'] === 'string'
        ? request.headers['idempotency-key'].trim() || undefined
        : undefined;
    const idempotencyKey = body.idempotencyKey ?? headerKey;

    if (idempotencyKey) {
      const existing = groupsByIdempotencyKey.get(idempotencyKey);
      if (existing) {
        if (existing.creatorAccountId === body.creatorAccountId) {
          return reply.status(200).send({ groupId: existing.groupId });
        }
        return reply.status(409).send({
          code: 'IDEMPOTENCY_CONFLICT',
          message: 'idempotencyKey already used for a different creatorAccountId',
        });
      }
    }

    const check = checkAccountAvailable(body.creatorAccountId);
    if (!check.ok) {
      return reply.status(check.status).send({ code: check.code, message: check.message });
    }
    const groupId = `grp_${randomUUID()}`;
    const group: GroupRecord = {
      groupId,
      creatorAccountId: body.creatorAccountId,
      creatorPlatformUserId: check.account.platformUserId,
      members: new Set([check.account.platformUserId]),
      promotedAccountIds: new Set(),
      writeForbidden: false,
      invites: new Map(),
      messagesByClientId: new Map(),
    };
    groups.set(groupId, group);
    if (idempotencyKey) {
      groupsByIdempotencyKey.set(idempotencyKey, {
        creatorAccountId: body.creatorAccountId,
        groupId,
      });
    }
    return reply.status(200).send({ groupId });
  });

  app.post('/groups/:groupId/invite', async (request, reply) => {
    const { groupId } = request.params as { groupId: string };
    const group = groups.get(groupId);
    if (!group) {
      return reply.status(404).send({ code: 'GROUP_NOT_FOUND', message: 'Group not found' });
    }
    const inviteLink = `https://mock-gateway.local/invite/${randomUUID()}`;
    const readyAfterMs = faults.inviteReadyAfterMs;
    const expireImmediately = faults.nextInviteFaults.shift() === 'expire_immediately';
    group.invites.set(inviteLink, {
      inviteLink,
      readyAtMs: Date.now() + readyAfterMs,
      expired: expireImmediately,
    });
    return reply.status(200).send({ inviteLink, readyAfterMs });
  });

  app.post('/groups/:groupId/join', async (request, reply) => {
    const { groupId } = request.params as { groupId: string };
    const { accountId, inviteLink } = z
      .object({ accountId: z.string().min(1), inviteLink: z.string().min(1) })
      .parse(request.body);

    const group = groups.get(groupId);
    if (!group) {
      return reply.status(404).send({ code: 'GROUP_NOT_FOUND', message: 'Group not found' });
    }
    const check = checkAccountAvailable(accountId);
    if (!check.ok) {
      return reply.status(check.status).send({ code: check.code, message: check.message });
    }
    if (group.members.has(check.account.platformUserId)) {
      return reply.status(409).send({ code: 'ALREADY_MEMBER', message: 'Account is already a member' });
    }

    const invite = group.invites.get(inviteLink);
    if (!invite || invite.expired) {
      return reply.status(410).send({ code: 'INVITE_EXPIRED', message: 'Invite link has expired' });
    }
    if (Date.now() < invite.readyAtMs) {
      return reply.status(409).send({ code: 'INVITE_NOT_READY', message: 'Invite link is not ready yet' });
    }

    if (!faults.dropJoinForAccounts.has(accountId)) {
      scheduleTimer(() => {
        if (!group.members.has(check.account.platformUserId)) {
          group.members.add(check.account.platformUserId);
          emitEvent('member_joined', {
            groupId,
            platformUserId: check.account.platformUserId,
          });
        }
      }, faults.joinDelayMs);
    }

    return reply.status(202).send({ accepted: true });
  });

  app.post('/groups/:groupId/promote', async (request, reply) => {
    const { groupId } = request.params as { groupId: string };
    const { byAccountId, accountId } = z
      .object({ byAccountId: z.string().min(1), accountId: z.string().min(1) })
      .parse(request.body);

    const group = groups.get(groupId);
    if (!group) {
      return reply.status(404).send({ code: 'GROUP_NOT_FOUND', message: 'Group not found' });
    }
    const byCheck = checkAccountAvailable(byAccountId);
    if (!byCheck.ok) {
      return reply.status(byCheck.status).send({ code: byCheck.code, message: byCheck.message });
    }
    if (group.creatorAccountId !== byAccountId || !group.members.has(group.creatorPlatformUserId)) {
      return reply.status(403).send({ code: 'NO_PERMISSION', message: 'Only group creator can promote' });
    }
    const targetAcc = getOrCreateAccount(accountId);
    if (!group.members.has(targetAcc.platformUserId)) {
      return reply.status(409).send({ code: 'NOT_MEMBER_YET', message: 'Target is not a member yet' });
    }
    group.promotedAccountIds.add(accountId);
    return reply.status(200).send({});
  });

  app.post('/groups/:groupId/kick', async (request, reply) => {
    const { groupId } = request.params as { groupId: string };
    const { byAccountId, targetPlatformUserId } = z
      .object({ byAccountId: z.string().min(1), targetPlatformUserId: z.string().min(1) })
      .parse(request.body);

    const group = groups.get(groupId);
    if (!group) {
      return reply.status(404).send({ code: 'GROUP_NOT_FOUND', message: 'Group not found' });
    }
    const byCheck = checkAccountAvailable(byAccountId);
    if (!byCheck.ok) {
      return reply.status(byCheck.status).send({ code: byCheck.code, message: byCheck.message });
    }
    if (!group.members.has(group.creatorPlatformUserId)) {
      return reply.status(409).send({ code: 'OWNER_LEFT', message: 'Group creator has left' });
    }
    const isAllowed =
      byAccountId === group.creatorAccountId || group.promotedAccountIds.has(byAccountId);
    if (!isAllowed || !group.members.has(byCheck.account.platformUserId)) {
      return reply.status(403).send({ code: 'NO_PERMISSION', message: 'No permission to kick' });
    }

    const kickFault = faults.nextKickFaults.shift();
    if (kickFault === 'timeout_land') {
      scheduleTimer(() => {
        if (group.members.delete(targetPlatformUserId)) {
          emitEvent('member_left', { groupId, platformUserId: targetPlatformUserId });
        }
      }, 200);
      return reply.status(504).send({ code: 'NETWORK_TIMEOUT', message: 'Kick timed out' });
    }
    if (kickFault === 'timeout_drop') {
      return reply.status(504).send({ code: 'NETWORK_TIMEOUT', message: 'Kick timed out' });
    }

    await sleep(faults.kickDelayMs);
    const removed = group.members.delete(targetPlatformUserId);
    if (removed) {
      scheduleTimer(() => {
        emitEvent('member_left', { groupId, platformUserId: targetPlatformUserId });
      }, 10);
    }
    return reply.status(200).send({ kicked: true });
  });

  app.post('/groups/:groupId/leave', async (request, reply) => {
    const { groupId } = request.params as { groupId: string };
    const { accountId } = z.object({ accountId: z.string().min(1) }).parse(request.body);

    const group = groups.get(groupId);
    if (!group) {
      return reply.status(404).send({ code: 'GROUP_NOT_FOUND', message: 'Group not found' });
    }
    const check = checkAccountAvailable(accountId);
    if (!check.ok) {
      return reply.status(check.status).send({ code: check.code, message: check.message });
    }
    if (faults.failLeaveForAccounts.has(accountId)) {
      return reply.status(500).send({ code: 'LEAVE_FAILED', message: 'Simulated leave failure' });
    }
    if (group.members.delete(check.account.platformUserId)) {
      scheduleTimer(() => {
        emitEvent('member_left', {
          groupId,
          platformUserId: check.account.platformUserId,
        });
      }, 10);
    }
    return reply.status(200).send({ ok: true });
  });

  app.get('/groups/:groupId/members', async (request, reply) => {
    const { groupId } = request.params as { groupId: string };
    const group = groups.get(groupId);
    if (!group) {
      return reply.status(404).send({ code: 'GROUP_NOT_FOUND', message: 'Group not found' });
    }
    return reply.status(200).send(
      Array.from(group.members).map((platformUserId) => ({ platformUserId })),
    );
  });

  // Send message
  app.post('/groups/:groupId/send', async (request, reply) => {
    const { groupId } = request.params as { groupId: string };
    const { accountId, clientMsgId, text } = z
      .object({
        accountId: z.string().min(1),
        clientMsgId: z.string().min(1),
        text: z.string(),
      })
      .parse(request.body);

    const group = groups.get(groupId);
    if (!group) {
      return reply.status(404).send({ code: 'GROUP_NOT_FOUND', message: 'Group not found' });
    }

    const check = checkAccountAvailable(accountId);
    if (!check.ok) {
      return reply.status(check.status).send({ code: check.code, message: check.message });
    }
    const acc = check.account;

    // Existing rate limit check: sending again during wait window resets timer!
    if (Date.now() < acc.rateLimitedUntilMs) {
      const retryAfterSeconds = Math.max(1, acc.rateLimitDurationSec);
      acc.rateLimitedUntilMs = Date.now() + retryAfterSeconds * 1000;
      return reply.status(429).send({
        code: 'RATE_LIMITED',
        retryAfterSeconds,
        message: 'Account is rate limited',
      });
    }

    if (group.writeForbidden) {
      return reply
        .status(403)
        .send({ code: 'GROUP_WRITE_FORBIDDEN', message: 'Group is not writable' });
    }

    if (!group.members.has(acc.platformUserId)) {
      return reply
        .status(403)
        .send({ code: 'SENDER_NOT_IN_GROUP', message: 'Sender is not in this group' });
    }

    // Check injected faults
    const fault = consumeSendFault(accountId, groupId);
    if (fault) {
      switch (fault.mode) {
        case 'rate_limit': {
          const retryAfterSeconds = fault.retryAfterSeconds ?? 2;
          acc.rateLimitDurationSec = retryAfterSeconds;
          acc.rateLimitedUntilMs = Date.now() + retryAfterSeconds * 1000;
          return reply.status(429).send({
            code: 'RATE_LIMITED',
            retryAfterSeconds,
            message: 'Account rate limited',
          });
        }
        case 'suspended': {
          triggerAccountStatus(accountId, 'suspended', false);
          return reply.status(403).send({ code: 'ACCOUNT_SUSPENDED', message: 'Account suspended' });
        }
        case 'session_expired': {
          triggerAccountStatus(accountId, 'session_expired', false);
          return reply.status(401).send({ code: 'SESSION_EXPIRED', message: 'Session expired' });
        }
        case 'group_write_forbidden': {
          group.writeForbidden = true;
          return reply
            .status(403)
            .send({ code: 'GROUP_WRITE_FORBIDDEN', message: 'Group write forbidden' });
        }
        case 'timeout_land': {
          const landAfterMs = fault.landAfterMs ?? 500;
          scheduleTimer(() => {
            landMessage(group, acc, clientMsgId, text);
          }, landAfterMs);
          return reply.status(504).send({ code: 'NETWORK_TIMEOUT', message: 'Gateway timeout' });
        }
        case 'timeout_drop': {
          return reply.status(504).send({ code: 'NETWORK_TIMEOUT', message: 'Gateway timeout' });
        }
        case 'async_fail': {
          const code = fault.asyncFailCode ?? 'GROUP_WRITE_FORBIDDEN';
          scheduleTimer(() => {
            if (code === 'GROUP_WRITE_FORBIDDEN') {
              group.writeForbidden = true;
            } else if (code === 'ACCOUNT_SUSPENDED') {
              triggerAccountStatus(accountId, 'suspended', true);
            }
            emitEvent('message_failed', { groupId, clientMsgId, code });
          }, faults.sendEventDelayMs);
          return reply.status(202).send({ accepted: true });
        }
      }
    }

    await sleep(faults.sendAckDelayMs);
    scheduleTimer(() => {
      landMessage(group, acc, clientMsgId, text);
    }, faults.sendEventDelayMs);

    return reply.status(202).send({ accepted: true });
  });

  app.get('/groups/:groupId/messages/by-client-id/:clientMsgId', async (request, reply) => {
    const { groupId, clientMsgId } = request.params as { groupId: string; clientMsgId: string };
    const group = groups.get(groupId);
    if (!group) {
      return reply.status(404).send({ code: 'NOT_FOUND', message: 'Group not found' });
    }
    const list = group.messagesByClientId.get(clientMsgId);
    if (!list || list.length === 0) {
      return reply.status(404).send({ code: 'NOT_FOUND', message: 'Message not found' });
    }
    // Spec 2.1: return earliest if multiple messages landed with the same clientMsgId
    return reply.status(200).send(list[0]);
  });

  // Media
  app.get('/media/:id', async (request, reply) => {
    const { id } = request.params as { id: string };
    const record = mediaStore.get(id);
    if (!record || (record.expiresAtMs !== null && Date.now() >= record.expiresAtMs)) {
      return reply.status(404).send({ code: 'MEDIA_NOT_FOUND', message: 'Media not found or expired' });
    }
    reply.header('Content-Type', record.contentType);
    return reply.status(200).send(record.data);
  });

  // SSE event stream
  app.get('/events', async (request, reply) => {
    const query = request.query as { since?: string };
    const hasSince = query.since !== undefined && query.since !== '';
    const sinceId = hasSince ? Number.parseInt(query.since!, 10) : null;

    reply.hijack();
    const res = reply.raw;
    res.writeHead(200, {
      'Content-Type': 'text/event-stream',
      'Cache-Control': 'no-cache',
      Connection: 'keep-alive',
    });
    res.write(': connected\n\n');

    if (sinceId !== null && !Number.isNaN(sinceId)) {
      for (const ev of events) {
        if (ev.eventId > sinceId) {
          const frame = formatSseFrame(ev);
          res.write(frame);
          if (faults.duplicateEvents) {
            res.write(frame);
          }
        }
      }
    }

    sseClients.add(res);
    request.raw.on('close', () => {
      sseClients.delete(res);
    });
  });

  // Test/Demo Control Endpoints
  app.post('/_control/reset', async () => {
    controller.reset();
    return { ok: true };
  });

  app.post('/_control/faults', async (request) => {
    const body = (request.body ?? {}) as Parameters<MockGatewayController['setFaults']>[0];
    controller.setFaults(body);
    return { ok: true };
  });

  app.post('/_control/emit-external-message', async (request) => {
    const body = z
      .object({
        groupId: z.string().min(1),
        senderPlatformUserId: z.string().min(1),
        text: z.string(),
        sentAt: z.string().optional(),
        msgId: z.string().optional(),
        mediaUrl: z.string().optional(),
      })
      .parse(request.body);
    const ev = controller.emitExternalMessage(body);
    return { ok: true, eventId: ev.eventId, msgId: ev.data.msgId };
  });

  app.post('/_control/account-status', async (request) => {
    const body = z
      .object({
        accountId: z.string().min(1),
        status: z.enum(['suspended', 'session_expired']),
        emitEvent: z.boolean().optional(),
      })
      .parse(request.body);
    controller.triggerAccountStatus(body.accountId, body.status, body.emitEvent ?? true);
    return { ok: true };
  });

  app.post('/_control/group-write-forbidden', async (request) => {
    const body = z
      .object({ groupId: z.string().min(1), forbidden: z.boolean() })
      .parse(request.body);
    controller.setGroupWriteForbidden(body.groupId, body.forbidden);
    return { ok: true };
  });

  app.post('/_control/expire-invite', async (request) => {
    const body = z
      .object({ groupId: z.string().min(1), inviteLink: z.string().optional() })
      .parse(request.body);
    controller.expireInvite(body.groupId, body.inviteLink);
    return { ok: true };
  });

  app.post('/_control/media', async (request) => {
    const body = z
      .object({
        id: z.string().min(1),
        contentBase64: z.string(),
        contentType: z.string().optional(),
        expiresAtMs: z.number().nullable().optional(),
      })
      .parse(request.body);
    controller.addMedia(
      body.id,
      Buffer.from(body.contentBase64, 'base64'),
      body.contentType ?? 'application/octet-stream',
      body.expiresAtMs ?? null,
    );
    return { ok: true };
  });

  app.post('/_control/disconnect-sse', async () => {
    controller.disconnectAllSse();
    return { ok: true };
  });

  app.addHook('onClose', async () => {
    clearAllTimers();
    controller.disconnectAllSse();
  });

  const controller: MockGatewayController = {
    app,
    reset() {
      clearAllTimers();
      controller.disconnectAllSse();
      accounts.clear();
      groups.clear();
      groupsByIdempotencyKey.clear();
      mediaStore.clear();
      events.length = 0;
      nextEventId = 1;
      faults = defaultFaults();
    },
    setFaults(partial) {
      if (partial.serviceUnavailable !== undefined) faults.serviceUnavailable = partial.serviceUnavailable;
      if (partial.duplicateEvents !== undefined) faults.duplicateEvents = partial.duplicateEvents;
      if (partial.inviteReadyAfterMs !== undefined) faults.inviteReadyAfterMs = partial.inviteReadyAfterMs;
      if (partial.joinDelayMs !== undefined) faults.joinDelayMs = partial.joinDelayMs;
      if (partial.sendAckDelayMs !== undefined) faults.sendAckDelayMs = partial.sendAckDelayMs;
      if (partial.sendEventDelayMs !== undefined) faults.sendEventDelayMs = partial.sendEventDelayMs;
      if (partial.kickDelayMs !== undefined) faults.kickDelayMs = partial.kickDelayMs;
      if (partial.dropJoinForAccounts !== undefined) {
        faults.dropJoinForAccounts = new Set(partial.dropJoinForAccounts);
      }
      if (partial.failLeaveForAccounts !== undefined) {
        faults.failLeaveForAccounts = new Set(partial.failLeaveForAccounts);
      }
      if (partial.nextSendFaults !== undefined) {
        faults.nextSendFaults = [...partial.nextSendFaults];
      }
      if (partial.nextInviteFaults !== undefined) {
        faults.nextInviteFaults = [...partial.nextInviteFaults];
      }
      if (partial.nextKickFaults !== undefined) {
        faults.nextKickFaults = [...partial.nextKickFaults];
      }
    },
    emitExternalMessage({ groupId, senderPlatformUserId, text, sentAt, msgId, mediaUrl }) {
      const group = groups.get(groupId);
      if (group) {
        group.members.add(senderPlatformUserId);
      }
      const payload: Record<string, unknown> = {
        groupId,
        msgId: msgId ?? `msg_${randomUUID()}`,
        senderPlatformUserId,
        text,
        sentAt: sentAt ?? new Date().toISOString(),
      };
      if (mediaUrl) {
        payload.mediaUrl = mediaUrl;
      }
      return emitEvent('message', payload);
    },
    triggerAccountStatus,
    setGroupWriteForbidden(groupId, forbidden) {
      const group = groups.get(groupId);
      if (group) {
        group.writeForbidden = forbidden;
      }
    },
    expireInvite(groupId, inviteLink) {
      const group = groups.get(groupId);
      if (!group) return;
      if (inviteLink) {
        const inv = group.invites.get(inviteLink);
        if (inv) inv.expired = true;
      } else {
        for (const inv of group.invites.values()) {
          inv.expired = true;
        }
      }
    },
    addMedia(id, data, contentType = 'application/octet-stream', expiresAtMs = null) {
      mediaStore.set(id, { contentType, data, expiresAtMs });
    },
    disconnectAllSse() {
      for (const res of sseClients) {
        if (!res.writableEnded) {
          res.end();
        }
      }
      sseClients.clear();
    },
    getEvents() {
      return [...events];
    },
    getSentMessageCount(groupId) {
      const group = groups.get(groupId);
      if (!group) return 0;
      let total = 0;
      for (const list of group.messagesByClientId.values()) {
        total += list.length;
      }
      return total;
    },
    getGroupCount() {
      return groups.size;
    },
  };

  return controller;
}
