import React, { useCallback, useEffect, useRef, useState } from 'react';
import { Link } from 'react-router-dom';
import { ApiClientError, apiRequest } from '../api/client';
import type { AccountDto, GroupDto, JobDto } from '../api/types';
import { useAuth } from '../context/AuthContext';

export const GroupsPage: React.FC = () => {
  const { isAdmin } = useAuth();
  const [groups, setGroups] = useState<GroupDto[]>([]);
  const [accounts, setAccounts] = useState<AccountDto[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  // Create group modal state
  const [showCreate, setShowCreate] = useState(false);
  const [creatorId, setCreatorId] = useState('');
  const [memberIds, setMemberIds] = useState<string[]>([]);
  const [creating, setCreating] = useState(false);
  const creatingRef = useRef(false);
  const createIdempotencyKeyRef = useRef<string | null>(null);
  const [activeJob, setActiveJob] = useState<{ jobId: string; job: JobDto } | null>(null);

  const loadData = useCallback(async () => {
    try {
      const [gData, aData] = await Promise.all([
        apiRequest<GroupDto[]>('/api/groups'),
        apiRequest<AccountDto[]>('/api/accounts'),
      ]);
      setGroups(gData);
      setAccounts(aData);
      setError(null);
    } catch (err) {
      setError(err instanceof ApiClientError ? `${err.code}: ${err.message}` : '加载群组失败');
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void loadData();
  }, [loadData]);

  // Poll active create-group job without overlapping requests
  const activeJobId = activeJob?.jobId ?? null;
  const activeJobRunning = activeJob?.job.status === 'running';
  useEffect(() => {
    if (!activeJobId || !activeJobRunning) return;
    let cancelled = false;
    let timer: number | null = null;
    const poll = async () => {
      try {
        const job = await apiRequest<JobDto>(`/api/jobs/${encodeURIComponent(activeJobId)}`);
        if (cancelled) return;
        setActiveJob({ jobId: activeJobId, job });
        if (job.status !== 'running') {
          void loadData();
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
  }, [activeJobId, activeJobRunning, loadData]);

  const onlineAccounts = accounts.filter((a) => a.status === 'online');

  const toggleMember = (id: string) => {
    createIdempotencyKeyRef.current = null;
    setMemberIds((prev) => (prev.includes(id) ? prev.filter((x) => x !== id) : [...prev, id]));
  };

  const handleCreateGroup = async (e: React.FormEvent) => {
    e.preventDefault();
    if (creatingRef.current) return;
    creatingRef.current = true;
    setCreating(true);
    setError(null);
    if (!createIdempotencyKeyRef.current) {
      createIdempotencyKeyRef.current =
        typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function'
          ? crypto.randomUUID()
          : `grp-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;
    }
    const idempotencyKey = createIdempotencyKeyRef.current;
    try {
      const { jobId } = await apiRequest<{ jobId: string }>('/api/groups', {
        method: 'POST',
        body: { creatorAccountId: creatorId, memberAccountIds: memberIds, idempotencyKey },
      });
      createIdempotencyKeyRef.current = null;
      setActiveJob({ jobId, job: { status: 'running', errors: [] } });
      setShowCreate(false);
      setCreatorId('');
      setMemberIds([]);
    } catch (err) {
      setError(err instanceof ApiClientError ? `${err.code}: ${err.message}` : '创建群组失败');
    } finally {
      creatingRef.current = false;
      setCreating(false);
    }
  };

  return (
    <div className="space-y-4">
      <div className="flex items-center justify-between">
        <div>
          <h1 className="text-lg font-semibold text-slate-900">群组管理</h1>
          <p className="text-sm text-slate-500">管理所有群组、成员角色、消息时间线与自动应答 Agent。</p>
        </div>
        <div className="flex items-center gap-2">
          <button
            type="button"
            onClick={() => void loadData()}
            className="px-3 py-1.5 rounded-lg border border-slate-300 bg-white text-sm text-slate-700 hover:bg-slate-50 cursor-pointer"
          >
            刷新
          </button>
          {isAdmin && (
            <button
              type="button"
              onClick={() => setShowCreate(true)}
              className="px-3 py-1.5 rounded-lg bg-slate-900 text-white text-sm font-medium hover:bg-slate-800 cursor-pointer"
            >
              新建群组
            </button>
          )}
        </div>
      </div>

      {error && (
        <div className="p-3 rounded-lg bg-red-50 border border-red-200 text-red-700 text-sm">
          {error}
        </div>
      )}

      {activeJob && (
        <div
          className={`p-3 rounded-lg border text-sm ${
            activeJob.job.status === 'failed'
              ? 'bg-red-50 border-red-200 text-red-800'
              : activeJob.job.status === 'finished'
                ? 'bg-emerald-50 border-emerald-200 text-emerald-800'
                : 'bg-blue-50 border-blue-200 text-blue-800'
          }`}
        >
          <div className="font-medium">
            建群任务 {activeJob.jobId}：{activeJob.job.status}
          </div>
          {activeJob.job.errors.length > 0 && (
            <ul className="mt-1 list-disc list-inside text-xs">
              {activeJob.job.errors.map((e, i) => (
                <li key={i}>
                  {e.step}: {e.code}
                </li>
              ))}
            </ul>
          )}
        </div>
      )}

      <div className="bg-white rounded-xl border border-slate-200 overflow-hidden">
        <table className="w-full text-sm text-left">
          <thead className="bg-slate-50 border-b border-slate-200 text-slate-600 text-xs uppercase">
            <tr>
              <th className="px-4 py-3 font-medium">群 ID</th>
              <th className="px-4 py-3 font-medium">状态</th>
              <th className="px-4 py-3 font-medium">群主</th>
              <th className="px-4 py-3 font-medium">成员数</th>
              <th className="px-4 py-3 font-medium">Agent / 自动踢人</th>
              <th className="px-4 py-3 font-medium text-right">详情</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-slate-100">
            {loading ? (
              <tr>
                <td colSpan={6} className="px-4 py-8 text-center text-slate-400">
                  加载中...
                </td>
              </tr>
            ) : groups.length === 0 ? (
              <tr>
                <td colSpan={6} className="px-4 py-8 text-center text-slate-400">
                  暂无群组
                </td>
              </tr>
            ) : (
              groups.map((g) => (
                <tr key={g.id} className="hover:bg-slate-50/70">
                  <td className="px-4 py-3 font-mono font-medium text-slate-900">
                    <Link to={`/groups/${encodeURIComponent(g.id)}`} className="hover:underline">
                      {g.id}
                    </Link>
                    <div className="text-xs text-slate-400">{g.gatewayGroupId}</div>
                  </td>
                  <td className="px-4 py-3">
                    <span
                      className={`inline-flex px-2 py-0.5 rounded-full text-xs font-medium border ${
                        g.status === 'active'
                          ? 'bg-emerald-50 text-emerald-700 border-emerald-200'
                          : g.status === 'unreachable'
                            ? 'bg-red-50 text-red-700 border-red-200'
                            : 'bg-slate-100 text-slate-600 border-slate-200'
                      }`}
                    >
                      {g.status}
                    </span>
                  </td>
                  <td className="px-4 py-3 font-mono text-xs">{g.creatorAccountId}</td>
                  <td className="px-4 py-3">{g.members.length}</td>
                  <td className="px-4 py-3 text-xs space-x-2">
                    <span
                      className={`px-2 py-0.5 rounded ${
                        g.agentEnabled
                          ? 'bg-indigo-100 text-indigo-700'
                          : 'bg-slate-100 text-slate-500'
                      }`}
                    >
                      Agent: {g.agentEnabled ? '开' : '关'}
                    </span>
                    <span
                      className={`px-2 py-0.5 rounded ${
                        g.autoKickEnabled
                          ? 'bg-amber-100 text-amber-800'
                          : 'bg-slate-100 text-slate-500'
                      }`}
                    >
                      AutoKick: {g.autoKickEnabled ? '开' : '关'}
                    </span>
                  </td>
                  <td className="px-4 py-3 text-right">
                    <Link
                      to={`/groups/${encodeURIComponent(g.id)}`}
                      className="text-indigo-600 hover:text-indigo-800 font-medium text-xs"
                    >
                      进入群详情 →
                    </Link>
                  </td>
                </tr>
              ))
            )}
          </tbody>
        </table>
      </div>

      {showCreate && isAdmin && (
        <div className="fixed inset-0 z-30 bg-black/40 flex items-center justify-center p-4">
          <div className="bg-white rounded-xl max-w-lg w-full p-6 shadow-xl border border-slate-200">
            <h2 className="text-base font-semibold text-slate-900 mb-1">新建群组</h2>
            <p className="text-xs text-slate-500 mb-4">
              所有账号必须为 online；勾选的第一个成员将被自动提升为管理员（admin）。
            </p>
            <form onSubmit={handleCreateGroup} className="space-y-4">
              <div>
                <label className="block text-xs font-medium text-slate-700 mb-1">
                  群主账号 (creatorAccountId)
                </label>
                <select
                  value={creatorId}
                  onChange={(e) => {
                    createIdempotencyKeyRef.current = null;
                    setCreatorId(e.target.value);
                    setMemberIds((prev) => prev.filter((x) => x !== e.target.value));
                  }}
                  required
                  className="w-full px-3 py-2 border border-slate-300 rounded-lg text-sm"
                >
                  <option value="">请选择 online 账号...</option>
                  {onlineAccounts.map((a) => (
                    <option key={a.id} value={a.id}>
                      {a.id} ({a.platformUserId})
                    </option>
                  ))}
                </select>
              </div>

              <div>
                <label className="block text-xs font-medium text-slate-700 mb-1">
                  拉入成员 (至少 1 个，第 1 个成为 admin)
                </label>
                <div className="border border-slate-200 rounded-lg p-3 space-y-2 max-h-48 overflow-y-auto">
                  {onlineAccounts
                    .filter((a) => a.id !== creatorId)
                    .map((a) => (
                      <label key={a.id} className="flex items-center gap-2 text-sm cursor-pointer">
                        <input
                          type="checkbox"
                          checked={memberIds.includes(a.id)}
                          onChange={() => toggleMember(a.id)}
                        />
                        <span className="font-mono">{a.id}</span>
                        <span className="text-xs text-slate-400">({a.platformUserId})</span>
                        {memberIds[0] === a.id && (
                          <span className="text-xs px-1.5 py-0.5 rounded bg-indigo-50 text-indigo-700">
                            将提权为 admin
                          </span>
                        )}
                      </label>
                    ))}
                  {onlineAccounts.filter((a) => a.id !== creatorId).length === 0 && (
                    <div className="text-xs text-slate-400">
                      请先在「账号列表」中将至少 2 个账号重连至 online。
                    </div>
                  )}
                </div>
              </div>

              <div className="flex justify-end gap-2 pt-2">
                <button
                  type="button"
                  onClick={() => setShowCreate(false)}
                  className="px-3 py-1.5 rounded-lg border border-slate-300 text-sm text-slate-700 cursor-pointer"
                >
                  取消
                </button>
                <button
                  type="submit"
                  disabled={creating || !creatorId || memberIds.length === 0}
                  className="px-4 py-1.5 rounded-lg bg-slate-900 text-white text-sm font-medium disabled:opacity-50 cursor-pointer"
                >
                  {creating ? '提交中...' : '创建'}
                </button>
              </div>
            </form>
          </div>
        </div>
      )}
    </div>
  );
};
