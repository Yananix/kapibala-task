import { isAllowedAccountTransition, type AccountStatus } from '@kapibala/shared';
import React, { useCallback, useEffect, useRef, useState } from 'react';
import { ApiClientError, apiRequest } from '../api/client';
import type { AccountDto } from '../api/types';
import { useAuth } from '../context/AuthContext';

const STATUS_BADGE: Record<AccountStatus, string> = {
  idle: 'bg-slate-100 text-slate-700 border-slate-200',
  online: 'bg-emerald-50 text-emerald-700 border-emerald-200',
  rate_limited: 'bg-amber-50 text-amber-700 border-amber-200',
  disconnected: 'bg-orange-50 text-orange-700 border-orange-200',
  suspended: 'bg-red-50 text-red-700 border-red-200',
  session_expired: 'bg-rose-50 text-rose-700 border-rose-200',
};

export const AccountsPage: React.FC = () => {
  const { isAdmin, subscribeWs } = useAuth();
  const [accounts, setAccounts] = useState<AccountDto[]>([]);
  const [loading, setLoading] = useState(true);
  const [busyIds, setBusyIds] = useState<Set<string>>(() => new Set());
  const busyRef = useRef<Set<string>>(new Set());
  const [error, setError] = useState<string | null>(null);

  const markBusy = (id: string, busy: boolean) => {
    if (busy) busyRef.current.add(id);
    else busyRef.current.delete(id);
    setBusyIds(new Set(busyRef.current));
  };

  const loadAccounts = useCallback(async () => {
    try {
      const data = await apiRequest<AccountDto[]>('/api/accounts');
      setAccounts(data);
      setError(null);
    } catch (err) {
      setError(err instanceof ApiClientError ? `${err.code}: ${err.message}` : '加载账号失败');
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void loadAccounts();
  }, [loadAccounts]);

  useEffect(() => {
    return subscribeWs((frame) => {
      if (frame.type === 'account_status_changed' || frame.type === 'account_terminal') {
        void loadAccounts();
      }
    });
  }, [subscribeWs, loadAccounts]);

  const handleConnect = async (account: AccountDto) => {
    if (busyRef.current.has(account.id)) return;
    markBusy(account.id, true);
    setError(null);
    try {
      await apiRequest(`/api/accounts/${encodeURIComponent(account.id)}/connect`, {
        method: 'POST',
      });
      await loadAccounts();
    } catch (err) {
      setError(err instanceof ApiClientError ? `${err.code}: ${err.message}` : '连接失败');
    } finally {
      markBusy(account.id, false);
    }
  };

  const handleTransition = async (account: AccountDto, to: AccountStatus) => {
    if (busyRef.current.has(account.id)) return;
    markBusy(account.id, true);
    setError(null);
    try {
      await apiRequest(`/api/accounts/${encodeURIComponent(account.id)}/transition`, {
        method: 'POST',
        body: { to, expectedFrom: account.status },
      });
      await loadAccounts();
    } catch (err) {
      setError(err instanceof ApiClientError ? `${err.code}: ${err.message}` : '状态更新失败');
      await loadAccounts();
    } finally {
      markBusy(account.id, false);
    }
  };

  return (
    <div className="space-y-4">
      <div className="flex items-center justify-between">
        <div>
          <h1 className="text-lg font-semibold text-slate-900">服务账号列表</h1>
          <p className="text-sm text-slate-500">
            实时展示账号状态；操作按钮仅在对应状态转移合法且为 admin 角色时显示。
          </p>
        </div>
        <button
          type="button"
          onClick={() => void loadAccounts()}
          className="px-3 py-1.5 rounded-lg border border-slate-300 bg-white text-sm text-slate-700 hover:bg-slate-50 cursor-pointer"
        >
          刷新
        </button>
      </div>

      {error && (
        <div className="p-3 rounded-lg bg-red-50 border border-red-200 text-red-700 text-sm">
          {error}
        </div>
      )}

      <div className="bg-white rounded-xl border border-slate-200 overflow-hidden">
        <table className="w-full text-sm text-left">
          <thead className="bg-slate-50 border-b border-slate-200 text-slate-600 text-xs uppercase">
            <tr>
              <th className="px-4 py-3 font-medium">账号 ID</th>
              <th className="px-4 py-3 font-medium">状态</th>
              <th className="px-4 py-3 font-medium">Platform User ID</th>
              <th className="px-4 py-3 font-medium">限流解除时间</th>
              {isAdmin && <th className="px-4 py-3 font-medium text-right">操作</th>}
            </tr>
          </thead>
          <tbody className="divide-y divide-slate-100">
            {loading ? (
              <tr>
                <td colSpan={isAdmin ? 5 : 4} className="px-4 py-8 text-center text-slate-400">
                  加载中...
                </td>
              </tr>
            ) : accounts.length === 0 ? (
              <tr>
                <td colSpan={isAdmin ? 5 : 4} className="px-4 py-8 text-center text-slate-400">
                  暂无账号
                </td>
              </tr>
            ) : (
              accounts.map((acc) => {
                // Button visibility strictly follows A1 transition matrix & spec 4.2:
                // - 重连 (connect): idle / disconnected -> online
                // - 标记离线: online / rate_limited -> disconnected
                // - 释放账号: online / disconnected -> idle
                const canReconnect =
                  (acc.status === 'idle' || acc.status === 'disconnected') &&
                  isAllowedAccountTransition(acc.status, 'online');
                const canDisconnect = isAllowedAccountTransition(acc.status, 'disconnected');
                const canRelease = isAllowedAccountTransition(acc.status, 'idle');
                const isBusy = busyIds.has(acc.id);

                return (
                  <tr key={acc.id} className="hover:bg-slate-50/70">
                    <td className="px-4 py-3 font-mono font-medium text-slate-900">{acc.id}</td>
                    <td className="px-4 py-3">
                      <span
                        className={`inline-flex items-center px-2.5 py-0.5 rounded-full text-xs font-medium border ${STATUS_BADGE[acc.status]}`}
                      >
                        {acc.status}
                      </span>
                    </td>
                    <td className="px-4 py-3 font-mono text-xs text-slate-600">
                      {acc.platformUserId ?? <span className="text-slate-400">null</span>}
                    </td>
                    <td className="px-4 py-3 text-xs text-slate-600">
                      {acc.rateLimitedUntil
                        ? new Date(acc.rateLimitedUntil).toLocaleString()
                        : '—'}
                    </td>
                    {isAdmin && (
                      <td className="px-4 py-3 text-right">
                        <div className="inline-flex items-center gap-2">
                          {canReconnect && (
                            <button
                              type="button"
                              disabled={isBusy}
                              onClick={() => void handleConnect(acc)}
                              className="px-2.5 py-1 rounded-md bg-emerald-600 text-white text-xs font-medium hover:bg-emerald-700 disabled:opacity-50 cursor-pointer"
                            >
                              重连
                            </button>
                          )}
                          {canDisconnect && (
                            <button
                              type="button"
                              disabled={isBusy}
                              onClick={() => void handleTransition(acc, 'disconnected')}
                              className="px-2.5 py-1 rounded-md bg-orange-500 text-white text-xs font-medium hover:bg-orange-600 disabled:opacity-50 cursor-pointer"
                            >
                              标记离线
                            </button>
                          )}
                          {canRelease && (
                            <button
                              type="button"
                              disabled={isBusy}
                              onClick={() => void handleTransition(acc, 'idle')}
                              className="px-2.5 py-1 rounded-md border border-slate-300 bg-white text-slate-700 text-xs font-medium hover:bg-slate-100 disabled:opacity-50 cursor-pointer"
                            >
                              释放账号
                            </button>
                          )}
                          {!canReconnect && !canDisconnect && !canRelease && (
                            <span className="text-xs text-slate-400">无可用操作</span>
                          )}
                        </div>
                      </td>
                    )}
                  </tr>
                );
              })
            )}
          </tbody>
        </table>
      </div>
    </div>
  );
};
