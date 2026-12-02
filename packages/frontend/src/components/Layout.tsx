import React, { useRef, useState } from 'react';
import { NavLink, Outlet, useNavigate } from 'react-router-dom';
import { useAuth } from '../context/AuthContext';

export const Layout: React.FC = () => {
  const { user, isAdmin, wsStatus, alerts, dismissAlert, logout } = useAuth();
  const navigate = useNavigate();
  const [loggingOut, setLoggingOut] = useState(false);
  const loggingOutRef = useRef(false);

  const handleLogout = async () => {
    if (loggingOutRef.current) return;
    loggingOutRef.current = true;
    setLoggingOut(true);
    try {
      await logout();
      navigate('/login', { replace: true });
    } finally {
      loggingOutRef.current = false;
      setLoggingOut(false);
    }
  };

  const navClass = ({ isActive }: { isActive: boolean }) =>
    `px-3 py-1.5 rounded-md text-sm font-medium transition-colors ${
      isActive
        ? 'bg-slate-900 text-white'
        : 'text-slate-600 hover:bg-slate-100 hover:text-slate-900'
    }`;

  const wsBadge =
    wsStatus === 'connected'
      ? { dot: 'bg-emerald-500', text: 'WS 已连接' }
      : wsStatus === 'connecting'
        ? { dot: 'bg-amber-400', text: 'WS 重连中' }
        : { dot: 'bg-slate-400', text: 'WS 未连接' };

  return (
    <div className="min-h-screen flex flex-col bg-slate-50">
      <header className="bg-white border-b border-slate-200 sticky top-0 z-20">
        <div className="max-w-7xl mx-auto px-6 h-14 flex items-center justify-between gap-4">
          <div className="flex items-center gap-6">
            <span className="font-semibold text-slate-900 tracking-tight">
              多账号群组消息控制台
            </span>
            <nav className="flex items-center gap-1">
              <NavLink to="/accounts" className={navClass}>
                账号列表
              </NavLink>
              <NavLink to="/groups" className={navClass}>
                群组管理
              </NavLink>
              <NavLink to="/sequences" className={navClass}>
                定时序列
              </NavLink>
            </nav>
          </div>

          <div className="flex items-center gap-4 text-sm">
            <span className="inline-flex items-center gap-1.5 px-2.5 py-1 rounded-full bg-slate-100 text-slate-700 text-xs font-medium">
              <span className={`w-2 h-2 rounded-full ${wsBadge.dot}`} />
              {wsBadge.text}
            </span>

            {user && (
              <div className="flex items-center gap-2">
                <span className="text-slate-700 font-medium">{user.username}</span>
                <span
                  className={`px-2 py-0.5 rounded text-xs font-semibold ${
                    isAdmin
                      ? 'bg-indigo-100 text-indigo-700'
                      : 'bg-slate-200 text-slate-700'
                  }`}
                >
                  {user.role}
                </span>
              </div>
            )}

            <button
              type="button"
              disabled={loggingOut}
              onClick={() => void handleLogout()}
              className="px-3 py-1.5 rounded-md border border-slate-300 text-slate-700 hover:bg-slate-100 disabled:opacity-50 text-xs font-medium cursor-pointer"
            >
              {loggingOut ? '退出中...' : '退出登录'}
            </button>
          </div>
        </div>
      </header>

      {alerts.length > 0 && (
        <div className="max-w-7xl w-full mx-auto px-6 pt-4 space-y-2">
          {alerts.map((alert) => (
            <div
              key={alert.id}
              className={`flex items-start justify-between gap-4 px-4 py-3 rounded-lg border text-sm ${
                alert.level === 'error'
                  ? 'bg-red-50 border-red-200 text-red-900'
                  : 'bg-amber-50 border-amber-200 text-amber-900'
              }`}
            >
              <div>
                <div className="font-semibold">
                  {alert.title} <span className="font-normal text-xs opacity-75">({alert.ts})</span>
                </div>
                <div className="text-xs mt-0.5">{alert.detail}</div>
              </div>
              <button
                type="button"
                onClick={() => dismissAlert(alert.id)}
                className="text-xs underline opacity-75 hover:opacity-100 cursor-pointer"
              >
                关闭
              </button>
            </div>
          ))}
        </div>
      )}

      <main className="max-w-7xl w-full mx-auto px-6 py-6 flex-1">
        <Outlet />
      </main>
    </div>
  );
};
