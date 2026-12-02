import type { WsEventFrame } from '@kapibala/shared';
import React, { createContext, useCallback, useContext, useEffect, useMemo, useState } from 'react';
import {
  apiRequest,
  refreshAccessToken,
  setAccessToken,
  setOnAuthLost,
} from '../api/client';
import type { UserInfo } from '../api/types';
import { wsClient, type WsListener, type WsStatus } from '../api/ws';

export interface ConsoleAlert {
  id: string;
  level: 'warning' | 'error';
  title: string;
  detail: string;
  ts: string;
}

interface AuthContextValue {
  user: UserInfo | null;
  isAdmin: boolean;
  loading: boolean;
  wsStatus: WsStatus;
  alerts: ConsoleAlert[];
  dismissAlert: (id: string) => void;
  login: (username: string, password: string) => Promise<void>;
  logout: () => Promise<void>;
  subscribeWs: (listener: WsListener) => () => void;
}

const AuthContext = createContext<AuthContextValue | null>(null);
let alertUid = 0;

export const AuthProvider: React.FC<{ children: React.ReactNode }> = ({ children }) => {
  const [user, setUser] = useState<UserInfo | null>(null);
  const [loading, setLoading] = useState(true);
  const [wsStatus, setWsStatus] = useState<WsStatus>('disconnected');
  const [alerts, setAlerts] = useState<ConsoleAlert[]>([]);

  const dismissAlert = useCallback((id: string) => {
    setAlerts((prev) => prev.filter((a) => a.id !== id));
  }, []);

  useEffect(() => {
    setOnAuthLost(() => {
      wsClient.stop();
      setAccessToken(null);
      setUser(null);
    });
    return () => setOnAuthLost(null);
  }, []);

  useEffect(() => {
    return wsClient.onStatusChange(setWsStatus);
  }, []);

  useEffect(() => {
    return wsClient.subscribe((frame: WsEventFrame) => {
      if (frame.type === 'inconsistency') {
        const p = frame.payload as { kind?: string; ref?: string; message?: string };
        setAlerts((prev) => [
          {
            id: `ws-${frame.seq}-${++alertUid}`,
            level: 'error',
            title: `数据不一致告警 (${p.kind ?? 'unknown'})`,
            detail: `${p.ref ? `[${p.ref}] ` : ''}${p.message ?? ''}`,
            ts: new Date().toLocaleTimeString(),
          },
          ...prev.slice(0, 9),
        ]);
      } else if (frame.type === 'account_terminal') {
        const p = frame.payload as { accountId?: string; status?: string };
        setAlerts((prev) => [
          {
            id: `ws-${frame.seq}-${++alertUid}`,
            level: 'warning',
            title: `账号进入终态: ${p.accountId ?? ''}`,
            detail: `当前状态已变更为 ${p.status ?? ''}，已从全部群移出并取消排队消息。`,
            ts: new Date().toLocaleTimeString(),
          },
          ...prev.slice(0, 9),
        ]);
      }
    });
  }, []);

  // Attempt silent refresh on page load via HttpOnly cookie
  useEffect(() => {
    let mounted = true;
    (async () => {
      try {
        const token = await refreshAccessToken();
        if (token && mounted) {
          const me = await apiRequest<UserInfo>('/api/auth/me');
          if (mounted) {
            setUser(me);
            wsClient.start();
          }
        }
      } catch {
        if (mounted) {
          setAccessToken(null);
          setUser(null);
        }
      } finally {
        if (mounted) setLoading(false);
      }
    })();
    return () => {
      mounted = false;
    };
  }, []);

  const login = useCallback(async (username: string, password: string) => {
    const res = await apiRequest<{ accessToken: string; user?: UserInfo }>('/api/auth/login', {
      method: 'POST',
      body: { username, password },
      skipAuthRefresh: true,
    });
    setAccessToken(res.accessToken);
    const me = res.user ?? (await apiRequest<UserInfo>('/api/auth/me'));
    setUser(me);
    wsClient.start();
  }, []);

  const logout = useCallback(async () => {
    try {
      await apiRequest('/api/auth/logout', { method: 'POST', skipAuthRefresh: true });
    } catch {
      // Ignore network/401 error on logout
    } finally {
      wsClient.stop();
      setAccessToken(null);
      setUser(null);
    }
  }, []);

  const subscribeWs = useCallback((listener: WsListener) => wsClient.subscribe(listener), []);

  const value = useMemo<AuthContextValue>(
    () => ({
      user,
      isAdmin: user?.role === 'admin',
      loading,
      wsStatus,
      alerts,
      dismissAlert,
      login,
      logout,
      subscribeWs,
    }),
    [user, loading, wsStatus, alerts, dismissAlert, login, logout, subscribeWs],
  );

  return <AuthContext.Provider value={value}>{children}</AuthContext.Provider>;
};

export function useAuth(): AuthContextValue {
  const ctx = useContext(AuthContext);
  if (!ctx) {
    throw new Error('useAuth must be used inside AuthProvider');
  }
  return ctx;
}
