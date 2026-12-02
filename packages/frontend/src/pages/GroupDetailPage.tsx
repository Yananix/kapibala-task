import type { DeliveryStatus } from '@kapibala/shared';
import React, { useCallback, useEffect, useRef, useState } from 'react';
import { Link, useParams } from 'react-router-dom';
import { ApiClientError, apiRequest } from '../api/client';
import type { AgentRunDto, GroupDto, JobDto, MessageDto, MessagesPageDto } from '../api/types';
import { useAuth } from '../context/AuthContext';

const DELIVERY_BADGE: Record<DeliveryStatus, string> = {
  queued: 'bg-slate-100 text-slate-700',
  accepted: 'bg-blue-100 text-blue-700',
  sent: 'bg-emerald-100 text-emerald-700',
  failed: 'bg-red-100 text-red-700',
  unknown: 'bg-amber-100 text-amber-800',
  cancelled: 'bg-rose-100 text-rose-700',
};

function messageKey(m: MessageDto): string {
  return m.msgId ? `m:${m.msgId}` : `c:${m.clientMsgId ?? m.sentAt}`;
}

const DELIVERY_RANK: Record<DeliveryStatus, number> = {
  queued: 1,
  accepted: 2,
  unknown: 2,
  sent: 3,
  failed: 3,
  cancelled: 3,
};

function combineMessagePair(base: MessageDto, incoming: MessageDto): MessageDto {
  const baseRank = base.deliveryStatus ? DELIVERY_RANK[base.deliveryStatus] : 0;
  const nextRank = incoming.deliveryStatus ? DELIVERY_RANK[incoming.deliveryStatus] : 0;
  const keepBase = baseRank > nextRank;
  const preferBaseSentAt =
    keepBase || (baseRank === nextRank && Boolean(base.msgId) && !incoming.msgId);

  return {
    ...base,
    ...incoming,
    msgId: incoming.msgId ?? base.msgId,
    clientMsgId: incoming.clientMsgId ?? base.clientMsgId,
    senderPlatformUserId: keepBase
      ? base.senderPlatformUserId || incoming.senderPlatformUserId
      : incoming.senderPlatformUserId || base.senderPlatformUserId,
    isOwn: base.isOwn || incoming.isOwn,
    text: keepBase ? base.text || incoming.text : incoming.text || base.text,
    sentAt: preferBaseSentAt ? base.sentAt : incoming.sentAt,
    deliveryStatus: keepBase ? base.deliveryStatus : incoming.deliveryStatus,
    failCode: keepBase ? base.failCode : incoming.failCode,
  };
}

export function mergeMessages(existing: MessageDto[], incoming: MessageDto[]): MessageDto[] {
  const byClient = new Map<string, MessageDto>();
  const byMsg = new Map<string, MessageDto>();
  const ordered: MessageDto[] = [];

  // F7: Iterate existing first, then incoming, and apply monotonic deliveryStatus progression.
  // Also coalesce out-of-order own messages when one row had only msgId and another had only clientMsgId.
  for (const m of [...existing, ...incoming]) {
    const existingByMsg = m.msgId ? byMsg.get(m.msgId) : undefined;
    const existingByClient = m.clientMsgId ? byClient.get(m.clientMsgId) : undefined;

    if (existingByMsg && existingByClient && existingByMsg !== existingByClient) {
      const combined = combineMessagePair(combineMessagePair(existingByMsg, existingByClient), m);
      Object.assign(existingByMsg, combined);
      const dupIdx = ordered.indexOf(existingByClient);
      if (dupIdx !== -1) {
        ordered.splice(dupIdx, 1);
      }
      if (existingByMsg.msgId) byMsg.set(existingByMsg.msgId, existingByMsg);
      if (existingByMsg.clientMsgId) byClient.set(existingByMsg.clientMsgId, existingByMsg);
      continue;
    }

    const prev = existingByMsg ?? existingByClient;
    if (prev) {
      Object.assign(prev, combineMessagePair(prev, m));
      if (prev.msgId) byMsg.set(prev.msgId, prev);
      if (prev.clientMsgId) byClient.set(prev.clientMsgId, prev);
    } else {
      const copy = { ...m };
      ordered.push(copy);
      if (copy.msgId) byMsg.set(copy.msgId, copy);
      if (copy.clientMsgId) byClient.set(copy.clientMsgId, copy);
    }
  }

  ordered.sort((a, b) => new Date(b.sentAt).getTime() - new Date(a.sentAt).getTime());
  return ordered;
}

export const GroupDetailPage: React.FC = () => {
  const { id } = useParams<{ id: string }>();
  const groupId = id ?? '';
  const { isAdmin, wsStatus, subscribeWs } = useAuth();
  const hadDisconnectRef = useRef(false);
  const activeGroupIdRef = useRef(groupId);
  activeGroupIdRef.current = groupId;
  const timelineRef = useRef<HTMLDivElement | null>(null);
  const prevNewestKeyRef = useRef<string | null>(null);
  const stickToBottomRef = useRef(true);

  const [group, setGroup] = useState<GroupDto | null>(null);
  const [messages, setMessages] = useState<MessageDto[]>([]);
  const [nextCursor, setNextCursor] = useState<string | null>(null);
  const [loadingOlder, setLoadingOlder] = useState(false);
  const [agentRuns, setAgentRuns] = useState<AgentRunDto[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState(null as string | null);

  // Send message state (with stable per-draft clientMsgId & synchronous double-submit guard)
  const [senderAccountId, setSenderAccountId] = useState('');
  const [messageText, setMessageText] = useState('');
  const [sending, setSending] = useState(false);
  const sendingRef = useRef(false);
  const draftClientMsgIdRef = useRef<string | null>(null);

  // Toggle & leave-all guards
  const [togglingFields, setTogglingFields] = useState<Set<string>>(() => new Set());
  const togglingRef = useRef<Set<string>>(new Set());
  const [leaving, setLeaving] = useState(false);
  const leavingRef = useRef(false);

  // Leave-all job
  const [leaveJob, setLeaveJob] = useState<{ jobId: string; job: JobDto } | null>(null);

  const loadGroup = useCallback(async () => {
    if (!groupId) return;
    const reqGroupId = groupId;
    const g = await apiRequest<GroupDto>(`/api/groups/${encodeURIComponent(reqGroupId)}`);
    if (activeGroupIdRef.current !== reqGroupId) return;
    setGroup(g);
    setSenderAccountId((prev) => {
      if (prev && g.members.some((m) => m.accountId === prev)) return prev;
      return g.members.find((m) => m.accountId)?.accountId ?? '';
    });
  }, [groupId]);

  const loadLatestMessages = useCallback(async () => {
    if (!groupId) return;
    const reqGroupId = groupId;
    const page = await apiRequest<MessagesPageDto>(
      `/api/groups/${encodeURIComponent(reqGroupId)}/messages?limit=50`,
    );
    if (activeGroupIdRef.current !== reqGroupId) return;
    setMessages((prev) => {
      if (prev.length === 0) {
        setNextCursor(page.nextCursor);
        return page.items;
      }
      if (page.nextCursor && page.items.length > 0) {
        const prevKeys = new Set(prev.map(messageKey));
        const oldestInPage = page.items[page.items.length - 1];
        if (oldestInPage && !prevKeys.has(messageKey(oldestInPage))) {
          setNextCursor((cur) => cur ?? page.nextCursor);
        }
      }
      return mergeMessages(prev, page.items);
    });
  }, [groupId]);

  const loadAgentRuns = useCallback(async () => {
    if (!groupId) return;
    const reqGroupId = groupId;
    const runs = await apiRequest<AgentRunDto[]>(
      `/api/groups/${encodeURIComponent(reqGroupId)}/agent-runs`,
    );
    if (activeGroupIdRef.current !== reqGroupId) return;
    setAgentRuns(runs);
  }, [groupId]);

  useEffect(() => {
    let active = true;
    setLoading(true);
    setGroup(null);
    setMessages([]);
    setAgentRuns([]);
    setLeaveJob(null);
    setMessageText('');
    setError(null);
    setNextCursor(null);
    draftClientMsgIdRef.current = null;
    hadDisconnectRef.current = false;
    prevNewestKeyRef.current = null;
    stickToBottomRef.current = true;
    Promise.all([loadGroup(), loadLatestMessages(), loadAgentRuns()])
      .then(() => {
        if (active) setError(null);
      })
      .catch((err) => {
        if (active) {
          setError(err instanceof ApiClientError ? `${err.code}: ${err.message}` : '加载群详情失败');
        }
      })
      .finally(() => {
        if (active) setLoading(false);
      });
    return () => {
      active = false;
    };
  }, [loadGroup, loadLatestMessages, loadAgentRuns]);

  // Refresh group/runs and ensure pagination cursor after WS reconnect
  useEffect(() => {
    if (wsStatus !== 'connected') {
      if (!loading) {
        hadDisconnectRef.current = true;
      }
      return;
    }
    if (hadDisconnectRef.current) {
      hadDisconnectRef.current = false;
      void loadGroup().catch(() => {});
      void loadAgentRuns().catch(() => {});
      void loadLatestMessages().catch(() => {});
    }
  }, [wsStatus, loading, loadGroup, loadAgentRuns, loadLatestMessages]);

  // Auto-scroll timeline to bottom on initial load or when a newer message arrives
  useEffect(() => {
    const el = timelineRef.current;
    if (!el || messages.length === 0) return;
    const newestKey = messageKey(messages[0]);
    const isInitial = prevNewestKeyRef.current === null;
    const hasNewerMessage = newestKey !== prevNewestKeyRef.current;
    prevNewestKeyRef.current = newestKey;
    if (isInitial || (hasNewerMessage && stickToBottomRef.current)) {
      el.scrollTop = el.scrollHeight;
    }
  }, [messages]);

  // Real-time WS updates (including full MessageDto replay via sinceSeq on reconnect)
  useEffect(() => {
    return subscribeWs((frame) => {
      const payload = frame.payload as Record<string, unknown>;
      const evGroupId = typeof payload.groupId === 'string' ? payload.groupId : undefined;
      if (frame.type === 'message' && (!evGroupId || evGroupId === groupId)) {
        // F7: Directly merge full MessageDto from WS event / sinceSeq replay so >50 burst messages
        // and backdated messages are never dropped by the 50-row HTTP page limit!
        if (typeof payload.text === 'string' && typeof payload.sentAt === 'string') {
          const dto: MessageDto = {
            msgId: typeof payload.msgId === 'string' ? payload.msgId : null,
            clientMsgId: typeof payload.clientMsgId === 'string' ? payload.clientMsgId : null,
            senderPlatformUserId:
              typeof payload.senderPlatformUserId === 'string' ? payload.senderPlatformUserId : '',
            isOwn: Boolean(payload.isOwn),
            text: payload.text,
            sentAt: payload.sentAt,
            deliveryStatus:
              typeof payload.deliveryStatus === 'string'
                ? (payload.deliveryStatus as DeliveryStatus)
                : null,
            failCode: typeof payload.failCode === 'string' ? payload.failCode : null,
          };
          setMessages((prev) => mergeMessages(prev, [dto]));
        } else {
          void loadLatestMessages().catch(() => {});
        }
      } else if (frame.type === 'agent_run' && (!evGroupId || evGroupId === groupId)) {
        void loadAgentRuns().catch(() => {});
        void loadGroup().catch(() => {});
      } else if (
        frame.type === 'account_terminal' ||
        (frame.type === 'sequence_run' && evGroupId === groupId)
      ) {
        void loadGroup().catch(() => {});
      }
    });
  }, [subscribeWs, groupId, loadLatestMessages, loadAgentRuns, loadGroup]);

  // Poll leave-all job without overlapping requests
  const leaveJobId = leaveJob?.jobId ?? null;
  const leaveJobRunning = leaveJob?.job.status === 'running';
  useEffect(() => {
    if (!leaveJobId || !leaveJobRunning) return;
    let cancelled = false;
    let timer: number | null = null;
    const poll = async () => {
      try {
        const job = await apiRequest<JobDto>(`/api/jobs/${encodeURIComponent(leaveJobId)}`);
        if (cancelled) return;
        setLeaveJob({ jobId: leaveJobId, job });
        if (job.status !== 'running') {
          void loadGroup().catch(() => {});
          return;
        }
      } catch {
        // Keep polling on transient network error
      }
      if (!cancelled) {
        timer = window.setTimeout(() => void poll(), 500);
      }
    };
    timer = window.setTimeout(() => void poll(), 500);
    return () => {
      cancelled = true;
      if (timer !== null) window.clearTimeout(timer);
    };
  }, [leaveJobId, leaveJobRunning, loadGroup]);

  const handleLoadOlder = async () => {
    if (!nextCursor || loadingOlder) return;
    const reqGroupId = groupId;
    setLoadingOlder(true);
    try {
      const page = await apiRequest<MessagesPageDto>(
        `/api/groups/${encodeURIComponent(reqGroupId)}/messages?before=${encodeURIComponent(nextCursor)}&limit=50`,
      );
      if (activeGroupIdRef.current !== reqGroupId) return;
      setMessages((prev) => mergeMessages(prev, page.items));
      setNextCursor(page.nextCursor);
    } catch (err) {
      if (activeGroupIdRef.current === reqGroupId) {
        setError(err instanceof ApiClientError ? `${err.code}: ${err.message}` : '加载更早消息失败');
      }
    } finally {
      if (activeGroupIdRef.current === reqGroupId) {
        setLoadingOlder(false);
      }
    }
  };

  const handleToggleSetting = async (field: 'agentEnabled' | 'autoKickEnabled') => {
    if (!group || togglingRef.current.has(field)) return;
    togglingRef.current.add(field);
    setTogglingFields(new Set(togglingRef.current));
    try {
      await apiRequest(`/api/groups/${encodeURIComponent(group.id)}`, {
        method: 'PATCH',
        body: { [field]: !group[field] },
      });
      await loadGroup();
    } catch (err) {
      setError(err instanceof ApiClientError ? `${err.code}: ${err.message}` : '更新设置失败');
    } finally {
      togglingRef.current.delete(field);
      setTogglingFields(new Set(togglingRef.current));
    }
  };

  const handleSend = async (e: React.FormEvent) => {
    e.preventDefault();
    const trimmed = messageText.trim();
    if (!senderAccountId || !trimmed || sendingRef.current) return;
    sendingRef.current = true;
    setSending(true);
    setError(null);
    if (!draftClientMsgIdRef.current) {
      draftClientMsgIdRef.current =
        typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function'
          ? crypto.randomUUID()
          : `msg-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;
    }
    const clientMsgId = draftClientMsgIdRef.current;
    try {
      await apiRequest(`/api/groups/${encodeURIComponent(groupId)}/send`, {
        method: 'POST',
        body: { accountId: senderAccountId, text: trimmed, clientMsgId },
      });
      draftClientMsgIdRef.current = null;
      setMessageText('');
      await loadLatestMessages();
    } catch (err) {
      setError(err instanceof ApiClientError ? `${err.code}: ${err.message}` : '发送消息失败');
    } finally {
      sendingRef.current = false;
      setSending(false);
    }
  };

  const handleLeaveAll = async () => {
    if (!group || leavingRef.current || leaveJob?.job.status === 'running' || group.status === 'left') {
      return;
    }
    if (!window.confirm('确认让该群内所有己方账号全员退群 (leave-all) 吗？此操作不可撤销。')) {
      return;
    }
    leavingRef.current = true;
    setLeaving(true);
    setError(null);
    try {
      const { jobId } = await apiRequest<{ jobId: string }>(
        `/api/groups/${encodeURIComponent(group.id)}/leave-all`,
        { method: 'POST' },
      );
      setLeaveJob({ jobId, job: { status: 'running', errors: [] } });
    } catch (err) {
      setError(err instanceof ApiClientError ? `${err.code}: ${err.message}` : '退群任务提交失败');
    } finally {
      leavingRef.current = false;
      setLeaving(false);
    }
  };

  if (loading) {
    return <div className="text-sm text-slate-500 py-8">加载群详情中...</div>;
  }

  if (!group) {
    return (
      <div className="space-y-3">
        <Link to="/groups" className="text-sm text-indigo-600 hover:underline">
          ← 返回群组列表
        </Link>
        <div className="p-4 rounded-lg bg-red-50 border border-red-200 text-red-700 text-sm">
          {error ?? '群组不存在'}
        </div>
      </div>
    );
  }

  const blockedRuns = agentRuns.filter((r) => r.status === 'blocked');

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-4">
        <div>
          <div className="flex items-center gap-2">
            <Link to="/groups" className="text-xs text-slate-500 hover:text-slate-800">
              ← 群组列表
            </Link>
            <span className="text-slate-300">/</span>
            <h1 className="text-lg font-semibold text-slate-900 font-mono">{group.id}</h1>
            <span
              className={`px-2 py-0.5 rounded-full text-xs font-medium border ${
                group.status === 'active'
                  ? 'bg-emerald-50 text-emerald-700 border-emerald-200'
                  : group.status === 'unreachable'
                    ? 'bg-red-50 text-red-700 border-red-200'
                    : 'bg-slate-100 text-slate-600 border-slate-200'
              }`}
            >
              {group.status}
            </span>
          </div>
          <p className="text-xs text-slate-500 mt-1 font-mono">
            gatewayGroupId: {group.gatewayGroupId} · 群主: {group.creatorAccountId}
          </p>
        </div>

        <div className="flex items-center gap-2">
          <Link
            to={`/sequences?groupId=${encodeURIComponent(group.id)}`}
            className="px-3 py-1.5 rounded-lg border border-slate-300 bg-white text-xs font-medium text-slate-700 hover:bg-slate-50"
          >
            定时序列
          </Link>

          {isAdmin && (
            <>
              <button
                type="button"
                disabled={togglingFields.has('agentEnabled')}
                onClick={() => void handleToggleSetting('agentEnabled')}
                className={`px-3 py-1.5 rounded-lg text-xs font-medium border disabled:opacity-50 cursor-pointer ${
                  group.agentEnabled
                    ? 'bg-indigo-600 text-white border-indigo-600'
                    : 'bg-white text-slate-700 border-slate-300'
                }`}
              >
                Agent: {group.agentEnabled ? '已开启' : '已关闭'}
              </button>
              <button
                type="button"
                disabled={togglingFields.has('autoKickEnabled')}
                onClick={() => void handleToggleSetting('autoKickEnabled')}
                className={`px-3 py-1.5 rounded-lg text-xs font-medium border disabled:opacity-50 cursor-pointer ${
                  group.autoKickEnabled
                    ? 'bg-amber-600 text-white border-amber-600'
                    : 'bg-white text-slate-700 border-slate-300'
                }`}
              >
                AutoKick: {group.autoKickEnabled ? '已开启' : '已关闭'}
              </button>
              <button
                type="button"
                disabled={leaving || leaveJob?.job.status === 'running' || group.status === 'left'}
                onClick={() => void handleLeaveAll()}
                className="px-3 py-1.5 rounded-lg bg-red-600 text-white text-xs font-medium hover:bg-red-700 disabled:opacity-50 cursor-pointer"
              >
                {leaving || leaveJob?.job.status === 'running' ? '退群中...' : '全员退群 (leave-all)'}
              </button>
            </>
          )}
        </div>
      </div>

      {blockedRuns.length > 0 && (
        <div className="p-4 rounded-xl bg-red-50 border-2 border-red-400 text-red-900 flex items-center justify-between gap-4">
          <div>
            <div className="font-semibold text-sm">
              ⚠ 有 {blockedRuns.length} 个 Agent Run 处于 BLOCKED 状态，需要人工介入！
            </div>
            <div className="text-xs mt-0.5">
              最近阻断 Run：{blockedRuns[0].id}（endReason: {blockedRuns[0].endReason ?? 'audit_blocked'}）
            </div>
          </div>
          <Link
            to={`/agent-runs/${encodeURIComponent(blockedRuns[0].id)}`}
            className="px-3 py-1.5 rounded-lg bg-red-600 text-white text-xs font-medium hover:bg-red-700 shrink-0"
          >
            查看详情
          </Link>
        </div>
      )}

      {error && (
        <div className="p-3 rounded-lg bg-red-50 border border-red-200 text-red-700 text-sm">
          {error}
        </div>
      )}

      {leaveJob && (
        <div
          className={`p-3 rounded-lg border text-sm ${
            leaveJob.job.status === 'failed'
              ? 'bg-red-50 border-red-200 text-red-800'
              : 'bg-blue-50 border-blue-200 text-blue-800'
          }`}
        >
          leave-all 任务 {leaveJob.jobId}：{leaveJob.job.status}
          {leaveJob.job.errors.length > 0 && (
            <span className="ml-2 text-xs">
              ({leaveJob.job.errors.map((e) => `${e.step}:${e.code}`).join(', ')})
            </span>
          )}
        </div>
      )}

      <div className="grid grid-cols-12 gap-6">
        {/* Left: Message Timeline */}
        <div className="col-span-8 bg-white rounded-xl border border-slate-200 flex flex-col">
          <div className="px-4 py-3 border-b border-slate-200 flex items-center justify-between">
            <h2 className="text-sm font-semibold text-slate-900">消息时间线</h2>
            {nextCursor && (
              <button
                type="button"
                disabled={loadingOlder}
                onClick={() => void handleLoadOlder()}
                className="px-2.5 py-1 rounded-md border border-slate-300 text-xs text-slate-700 hover:bg-slate-50 disabled:opacity-50 cursor-pointer"
              >
                {loadingOlder ? '加载中...' : '加载更早'}
              </button>
            )}
          </div>

          <div
            ref={timelineRef}
            onScroll={(e) => {
              const el = e.currentTarget;
              stickToBottomRef.current = el.scrollHeight - el.scrollTop - el.clientHeight < 60;
            }}
            className="p-4 space-y-3 max-h-[520px] overflow-y-auto flex-1"
          >
            {messages.length === 0 ? (
              <div className="text-center text-sm text-slate-400 py-12">暂无消息</div>
            ) : (
              [...messages].reverse().map((m) => (
                <div
                  key={messageKey(m)}
                  className={`p-3 rounded-lg border text-sm ${
                    m.isOwn
                      ? 'bg-indigo-50/60 border-indigo-200 ml-8'
                      : 'bg-slate-50 border-slate-200 mr-8'
                  }`}
                >
                  <div className="flex items-center justify-between gap-2 text-xs text-slate-500 mb-1">
                    <div className="flex items-center gap-2">
                      <span className="font-mono font-medium text-slate-800">
                        {m.senderPlatformUserId}
                      </span>
                      {m.isOwn && (
                        <span className="px-1.5 py-0.5 rounded bg-indigo-100 text-indigo-700 text-[11px]">
                          己方
                        </span>
                      )}
                      {m.isOwn && m.deliveryStatus && (
                        <span
                          className={`px-1.5 py-0.5 rounded text-[11px] font-medium ${DELIVERY_BADGE[m.deliveryStatus]}`}
                        >
                          {m.deliveryStatus}
                          {m.failCode ? ` (${m.failCode})` : ''}
                        </span>
                      )}
                    </div>
                    <span>{new Date(m.sentAt).toLocaleString()}</span>
                  </div>
                  <div className="text-slate-900 whitespace-pre-wrap break-words">{m.text}</div>
                </div>
              ))
            )}
          </div>

          {isAdmin && (
            <form
              onSubmit={handleSend}
              className="p-3 border-t border-slate-200 bg-slate-50 flex items-center gap-2"
            >
              <select
                value={senderAccountId}
                disabled={sending}
                onChange={(e) => {
                  setSenderAccountId(e.target.value);
                  draftClientMsgIdRef.current = null;
                }}
                className="px-2.5 py-2 border border-slate-300 rounded-lg bg-white text-xs font-mono disabled:opacity-50"
                required
              >
                <option value="">选择发送账号</option>
                {group.members
                  .filter((m) => m.accountId)
                  .map((m) => (
                    <option key={m.accountId!} value={m.accountId!}>
                      {m.accountId} ({m.role})
                    </option>
                  ))}
              </select>
              <input
                type="text"
                value={messageText}
                disabled={sending}
                onChange={(e) => {
                  setMessageText(e.target.value);
                  draftClientMsgIdRef.current = null;
                }}
                placeholder="输入要发送的消息内容..."
                className="flex-1 px-3 py-2 border border-slate-300 rounded-lg bg-white text-sm focus:outline-none focus:ring-2 focus:ring-slate-900 disabled:opacity-50"
              />
              <button
                type="submit"
                disabled={sending || !senderAccountId || !messageText.trim()}
                className="px-4 py-2 rounded-lg bg-slate-900 text-white text-sm font-medium hover:bg-slate-800 disabled:opacity-50 cursor-pointer"
              >
                发送
              </button>
            </form>
          )}
        </div>

        {/* Right: Members & Recent Agent Runs */}
        <div className="col-span-4 space-y-6">
          <div className="bg-white rounded-xl border border-slate-200 p-4">
            <h2 className="text-sm font-semibold text-slate-900 mb-3">
              群成员 ({group.members.length})
            </h2>
            {group.members.length === 0 ? (
              <div className="text-xs text-slate-400">暂无成员</div>
            ) : (
              <ul className="divide-y divide-slate-100 text-xs">
                {group.members.map((m) => (
                  <li key={m.platformUserId} className="py-2 flex items-center justify-between">
                    <div>
                      <div className="font-mono font-medium text-slate-800">
                        {m.accountId ?? m.platformUserId}
                      </div>
                      <div className="font-mono text-[11px] text-slate-400">{m.platformUserId}</div>
                    </div>
                    <span
                      className={`px-2 py-0.5 rounded font-medium ${
                        m.role === 'creator'
                          ? 'bg-purple-100 text-purple-700'
                          : m.role === 'admin'
                            ? 'bg-indigo-100 text-indigo-700'
                            : 'bg-slate-100 text-slate-600'
                      }`}
                    >
                      {m.role}
                    </span>
                  </li>
                ))}
              </ul>
            )}
          </div>

          <div className="bg-white rounded-xl border border-slate-200 p-4">
            <h2 className="text-sm font-semibold text-slate-900 mb-3">
              最近 Agent Runs ({agentRuns.length})
            </h2>
            {agentRuns.length === 0 ? (
              <div className="text-xs text-slate-400">暂无 Agent 运行记录</div>
            ) : (
              <ul className="space-y-2">
                {agentRuns.map((run) => {
                  const isBlocked = run.status === 'blocked';
                  return (
                    <li key={run.id}>
                      <Link
                        to={`/agent-runs/${encodeURIComponent(run.id)}`}
                        className={`block p-3 rounded-lg border transition-colors ${
                          isBlocked
                            ? 'bg-red-50 border-red-400 ring-1 ring-red-300 hover:bg-red-100/70'
                            : 'bg-slate-50 border-slate-200 hover:bg-slate-100'
                        }`}
                      >
                        <div className="flex items-center justify-between gap-2">
                          <span className="font-mono text-xs font-medium text-slate-900 truncate">
                            {run.id}
                          </span>
                          <span
                            className={`px-2 py-0.5 rounded-full text-[11px] font-semibold ${
                              isBlocked
                                ? 'bg-red-600 text-white'
                                : run.status === 'finished'
                                  ? 'bg-emerald-100 text-emerald-700'
                                  : run.status === 'running'
                                    ? 'bg-blue-100 text-blue-700'
                                    : 'bg-amber-100 text-amber-800'
                            }`}
                          >
                            {isBlocked ? 'BLOCKED ⚠' : run.status}
                          </span>
                        </div>
                        <div className="text-[11px] text-slate-600 mt-1">
                          endReason: <span className="font-mono">{run.endReason ?? '—'}</span>
                        </div>
                        {run.summary && (
                          <div className="text-xs text-slate-700 mt-1 line-clamp-2">{run.summary}</div>
                        )}
                      </Link>
                    </li>
                  );
                })}
              </ul>
            )}
          </div>
        </div>
      </div>
    </div>
  );
};
