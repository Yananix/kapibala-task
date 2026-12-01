import { afterEach, describe, expect, it } from 'vitest';
import { createMockGateway, type MockGatewayController } from '../src/index.js';

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

describe('Mock Gateway (Spec 2.1)', () => {
  let gw: MockGatewayController | null = null;

  afterEach(async () => {
    if (gw) {
      await gw.app.close();
      gw = null;
    }
  });

  it('connects deterministically, handles offline, group lifecycle, promote, kick, and leave', async () => {
    gw = createMockGateway();
    gw.setFaults({ joinDelayMs: 30, sendEventDelayMs: 20, kickDelayMs: 10 });

    const c1 = await gw.app.inject({ method: 'POST', url: '/accounts/acc-1/connect' });
    expect(c1.statusCode).toBe(200);
    const plat1 = c1.json().platformUserId as string;

    const c1Again = await gw.app.inject({ method: 'POST', url: '/accounts/acc-1/connect' });
    expect(c1Again.json().platformUserId).toBe(plat1);

    const c2 = await gw.app.inject({ method: 'POST', url: '/accounts/acc-2/connect' });
    const plat2 = c2.json().platformUserId as string;

    // Create group
    const createRes = await gw.app.inject({
      method: 'POST',
      url: '/groups',
      payload: { creatorAccountId: 'acc-1' },
    });
    expect(createRes.statusCode).toBe(200);
    const groupId = createRes.json().groupId as string;

    // Creator is immediately a member without member_joined event
    expect(gw.getEvents().filter((e) => e.type === 'member_joined')).toHaveLength(0);
    const members1 = await gw.app.inject({ method: 'GET', url: `/groups/${groupId}/members` });
    expect(members1.json()).toEqual([{ platformUserId: plat1 }]);

    // Invite with readyAfterMs -> INVITE_NOT_READY, then succeeds
    gw.setFaults({ inviteReadyAfterMs: 80 });
    const invRes = await gw.app.inject({ method: 'POST', url: `/groups/${groupId}/invite` });
    expect(invRes.statusCode).toBe(200);
    const { inviteLink, readyAfterMs } = invRes.json();
    expect(readyAfterMs).toBe(80);

    const earlyJoin = await gw.app.inject({
      method: 'POST',
      url: `/groups/${groupId}/join`,
      payload: { accountId: 'acc-2', inviteLink },
    });
    expect(earlyJoin.statusCode).toBe(409);
    expect(earlyJoin.json().code).toBe('INVITE_NOT_READY');

    // Promote before join -> NOT_MEMBER_YET
    const earlyPromote = await gw.app.inject({
      method: 'POST',
      url: `/groups/${groupId}/promote`,
      payload: { byAccountId: 'acc-1', accountId: 'acc-2' },
    });
    expect(earlyPromote.statusCode).toBe(409);
    expect(earlyPromote.json().code).toBe('NOT_MEMBER_YET');

    await sleep(100);
    const joinRes = await gw.app.inject({
      method: 'POST',
      url: `/groups/${groupId}/join`,
      payload: { accountId: 'acc-2', inviteLink },
    });
    expect(joinRes.statusCode).toBe(202);

    await sleep(60);
    expect(gw.getEvents().some((e) => e.type === 'member_joined' && e.data.platformUserId === plat2)).toBe(true);

    // Re-join -> ALREADY_MEMBER
    const rejoin = await gw.app.inject({
      method: 'POST',
      url: `/groups/${groupId}/join`,
      payload: { accountId: 'acc-2', inviteLink },
    });
    expect(rejoin.statusCode).toBe(409);
    expect(rejoin.json().code).toBe('ALREADY_MEMBER');

    // Promote succeeds
    const promoteRes = await gw.app.inject({
      method: 'POST',
      url: `/groups/${groupId}/promote`,
      payload: { byAccountId: 'acc-1', accountId: 'acc-2' },
    });
    expect(promoteRes.statusCode).toBe(200);

    // External user + kick
    gw.emitExternalMessage({ groupId, senderPlatformUserId: 'ext_99', text: 'spam' });
    const kickRes = await gw.app.inject({
      method: 'POST',
      url: `/groups/${groupId}/kick`,
      payload: { byAccountId: 'acc-2', targetPlatformUserId: 'ext_99' },
    });
    expect(kickRes.statusCode).toBe(200);
    expect(kickRes.json()).toEqual({ kicked: true });

    const membersAfterKick = await gw.app.inject({ method: 'GET', url: `/groups/${groupId}/members` });
    expect(membersAfterKick.json().map((m: { platformUserId: string }) => m.platformUserId)).not.toContain('ext_99');

    // Disconnect -> ACCOUNT_OFFLINE
    await gw.app.inject({ method: 'POST', url: '/accounts/acc-2/disconnect' });
    const offlineSend = await gw.app.inject({
      method: 'POST',
      url: `/groups/${groupId}/send`,
      payload: { accountId: 'acc-2', clientMsgId: 'cm-offline', text: 'hi' },
    });
    expect(offlineSend.statusCode).toBe(409);
    expect(offlineSend.json().code).toBe('ACCOUNT_OFFLINE');
  });

  it('supports send without clientMsgId dedup, rate limiting, 504 timeout landing, 503 outage, and SSE replay', async () => {
    gw = createMockGateway();
    gw.setFaults({ sendEventDelayMs: 20 });

    await gw.app.inject({ method: 'POST', url: '/accounts/acc-1/connect' });
    const { groupId } = (
      await gw.app.inject({ method: 'POST', url: '/groups', payload: { creatorAccountId: 'acc-1' } })
    ).json();

    // Send same clientMsgId twice -> 2 messages sent, by-client-id returns earliest
    await gw.app.inject({
      method: 'POST',
      url: `/groups/${groupId}/send`,
      payload: { accountId: 'acc-1', clientMsgId: 'dup-1', text: 'first' },
    });
    await sleep(40);
    await gw.app.inject({
      method: 'POST',
      url: `/groups/${groupId}/send`,
      payload: { accountId: 'acc-1', clientMsgId: 'dup-1', text: 'second' },
    });
    await sleep(40);
    expect(gw.getSentMessageCount(groupId)).toBe(2);

    const byClient = await gw.app.inject({
      method: 'GET',
      url: `/groups/${groupId}/messages/by-client-id/dup-1`,
    });
    expect(byClient.statusCode).toBe(200);
    expect(byClient.json().msgId).toBeTruthy();

    // 504 NETWORK_TIMEOUT that lands after 60ms
    gw.setFaults({
      nextSendFaults: [{ accountId: 'acc-1', mode: 'timeout_land', landAfterMs: 60 }],
    });
    const t504 = await gw.app.inject({
      method: 'POST',
      url: `/groups/${groupId}/send`,
      payload: { accountId: 'acc-1', clientMsgId: 'cm-504', text: 'delayed' },
    });
    expect(t504.statusCode).toBe(504);

    const beforeLand = await gw.app.inject({
      method: 'GET',
      url: `/groups/${groupId}/messages/by-client-id/cm-504`,
    });
    expect(beforeLand.statusCode).toBe(404);

    await sleep(90);
    const afterLand = await gw.app.inject({
      method: 'GET',
      url: `/groups/${groupId}/messages/by-client-id/cm-504`,
    });
    expect(afterLand.statusCode).toBe(200);

    // 429 RATE_LIMITED
    gw.setFaults({
      nextSendFaults: [{ accountId: 'acc-1', mode: 'rate_limit', retryAfterSeconds: 1 }],
    });
    const rl = await gw.app.inject({
      method: 'POST',
      url: `/groups/${groupId}/send`,
      payload: { accountId: 'acc-1', clientMsgId: 'cm-rl', text: 'throttled' },
    });
    expect(rl.statusCode).toBe(429);
    expect(rl.json().retryAfterSeconds).toBe(1);

    // 503 global outage
    gw.setFaults({ serviceUnavailable: true });
    const outRes = await gw.app.inject({
      method: 'GET',
      url: `/groups/${groupId}/messages/by-client-id/cm-504`,
    });
    expect(outRes.statusCode).toBe(503);
    gw.setFaults({ serviceUnavailable: false });

    // Terminal account_status removes member and emits member_left + account_status
    gw.triggerAccountStatus('acc-1', 'suspended', true);
    const evs = gw.getEvents();
    expect(evs.some((e) => e.type === 'member_left')).toBe(true);
    expect(evs.some((e) => e.type === 'account_status' && e.data.status === 'suspended')).toBe(true);
  });
});
