import React, { useCallback, useEffect, useRef, useState } from 'react';
import { Link, useParams } from 'react-router-dom';
import { ApiClientError, apiRequest } from '../api/client';
import type { AgentRunDto } from '../api/types';
import { useAuth } from '../context/AuthContext';

export const AgentRunDetailPage: React.FC = () => {
  const { id } = useParams<{ id: string }>();
  const runId = id ?? '';
  const activeRunIdRef = useRef(runId);
  activeRunIdRef.current = runId;
  const { subscribeWs } = useAuth();

  const [run, setRun] = useState<AgentRunDto | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [expandedRaw, setExpandedRaw] = useState<Record<number, boolean>>({});

  const loadRun = useCallback(async () => {
    if (!runId) return;
    const reqRunId = runId;
    try {
      const data = await apiRequest<AgentRunDto>(`/api/agent-runs/${encodeURIComponent(reqRunId)}`);
      if (activeRunIdRef.current !== reqRunId) return;
      setRun(data);
      setError(null);
    } catch (err) {
      if (activeRunIdRef.current !== reqRunId) return;
      setError(err instanceof ApiClientError ? `${err.code}: ${err.message}` : '加载 Agent 运行详情失败');
    } finally {
      if (activeRunIdRef.current === reqRunId) {
        setLoading(false);
      }
    }
  }, [runId]);

  useEffect(() => {
    setLoading(true);
    setRun(null);
    setError(null);
    setExpandedRaw({});
    void loadRun();
  }, [loadRun]);

  useEffect(() => {
    return subscribeWs((frame) => {
      if (frame.type === 'agent_run') {
        const payload = frame.payload as { runId?: string };
        if (!payload.runId || payload.runId === runId) {
          void loadRun();
        }
      }
    });
  }, [subscribeWs, runId, loadRun]);

  if (loading) {
    return <div className="text-sm text-slate-500 py-8">加载 Agent 运行详情中...</div>;
  }

  if (!run) {
    return (
      <div className="space-y-3">
        <Link to="/groups" className="text-sm text-indigo-600 hover:underline">
          ← 返回群组列表
        </Link>
        <div className="p-4 rounded-lg bg-red-50 border border-red-200 text-red-700 text-sm">
          {error ?? '未找到该 Agent Run'}
        </div>
      </div>
    );
  }

  const steps = run.steps ?? [];

  return (
    <div className="space-y-6">
      <div className="flex items-center justify-between">
        <div>
          <div className="flex items-center gap-2 text-xs text-slate-500 mb-1">
            <Link to={`/groups/${encodeURIComponent(run.groupId)}`} className="hover:underline">
              ← 返回群 {run.groupId}
            </Link>
          </div>
          <div className="flex items-center gap-3">
            <h1 className="text-lg font-semibold text-slate-900 font-mono">
              Agent Run: {run.id}
            </h1>
            <span
              className={`px-2.5 py-0.5 rounded-full text-xs font-semibold ${
                run.status === 'blocked'
                  ? 'bg-red-600 text-white'
                  : run.status === 'finished'
                    ? 'bg-emerald-100 text-emerald-700'
                    : run.status === 'running'
                      ? 'bg-blue-100 text-blue-700'
                      : 'bg-amber-100 text-amber-800'
              }`}
            >
              {run.status}
            </span>
          </div>
          <div className="text-xs text-slate-600 mt-1 space-x-4">
            <span>
              endReason: <span className="font-mono">{run.endReason ?? '—'}</span>
            </span>
            {run.summary && <span>summary: {run.summary}</span>}
          </div>
        </div>

        <button
          type="button"
          onClick={() => void loadRun()}
          className="px-3 py-1.5 rounded-lg border border-slate-300 bg-white text-sm text-slate-700 hover:bg-slate-50 cursor-pointer"
        >
          刷新
        </button>
      </div>

      {run.status === 'blocked' && (
        <div className="p-4 rounded-xl bg-red-50 border-2 border-red-400 text-red-900 text-sm">
          <div className="font-semibold">⚠ 该 Agent Run 已被阻断 (status = blocked)</div>
          <div className="text-xs mt-1">
            原因：{run.endReason ?? 'audit_blocked'}。审计连续失败，相关写操作未执行。
          </div>
        </div>
      )}

      <div className="space-y-3">
        <h2 className="text-sm font-semibold text-slate-900">执行步骤 ({steps.length})</h2>
        {steps.length === 0 ? (
          <div className="bg-white rounded-xl border border-slate-200 p-8 text-center text-sm text-slate-400">
            暂无步骤记录
          </div>
        ) : (
          steps.map((step, idx) => {
            const isProtocolErr = step.kind === 'protocol_error';
            const showRaw = Boolean(expandedRaw[idx]);

            return (
              <div
                key={idx}
                className={`bg-white rounded-xl border p-4 space-y-3 ${
                  isProtocolErr
                    ? 'border-red-300 bg-red-50/30'
                    : step.isError
                      ? 'border-amber-300'
                      : 'border-slate-200'
                }`}
              >
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <div className="flex items-center gap-2">
                    <span className="text-xs font-mono text-slate-500">#{idx + 1}</span>
                    <span
                      className={`px-2 py-0.5 rounded text-xs font-semibold ${
                        isProtocolErr
                          ? 'bg-red-100 text-red-700'
                          : step.kind === 'final'
                            ? 'bg-emerald-100 text-emerald-700'
                            : 'bg-indigo-100 text-indigo-700'
                      }`}
                    >
                      {step.kind}
                    </span>
                    {step.name && (
                      <span className="font-mono text-sm font-semibold text-slate-900">
                        {step.name}
                      </span>
                    )}
                    {step.toolUseId && (
                      <span className="font-mono text-xs text-slate-400">({step.toolUseId})</span>
                    )}
                  </div>

                  <div className="flex items-center gap-2 text-xs">
                    {step.auditVerdict && (
                      <span
                        className={`px-2 py-0.5 rounded font-medium ${
                          step.auditVerdict === 'pass'
                            ? 'bg-emerald-100 text-emerald-700'
                            : 'bg-red-100 text-red-700'
                        }`}
                      >
                        audit: {step.auditVerdict}
                      </span>
                    )}
                    {step.isError && (
                      <span className="px-2 py-0.5 rounded bg-red-100 text-red-700 font-mono font-medium">
                        error: {step.errorCode ?? 'ERROR'}
                      </span>
                    )}
                  </div>
                </div>

                {step.input !== null && (
                  <div>
                    <div className="text-[11px] font-medium text-slate-500 mb-1">入参 (input)</div>
                    <pre className="p-2.5 rounded-lg bg-slate-900 text-slate-100 text-xs overflow-x-auto">
                      {JSON.stringify(step.input, null, 2)}
                    </pre>
                  </div>
                )}

                {step.resultSummary && (
                  <div>
                    <div className="text-[11px] font-medium text-slate-500 mb-1">
                      结果摘要 (resultSummary)
                    </div>
                    <div className="p-2.5 rounded-lg bg-slate-50 border border-slate-200 text-xs text-slate-800 whitespace-pre-wrap break-words">
                      {step.resultSummary}
                    </div>
                  </div>
                )}

                {step.rawResponse !== null && (
                  <div>
                    <button
                      type="button"
                      onClick={() =>
                        setExpandedRaw((prev) => ({ ...prev, [idx]: !prev[idx] }))
                      }
                      className="text-xs text-indigo-600 hover:text-indigo-800 font-medium cursor-pointer"
                    >
                      {showRaw ? '收起原始响应体 (rawResponse)' : '查看原始响应体 (rawResponse)'}
                    </button>
                    {showRaw && (
                      <pre className="mt-2 p-3 rounded-lg bg-slate-950 text-amber-200 text-xs overflow-x-auto whitespace-pre-wrap break-all">
                        {step.rawResponse}
                      </pre>
                    )}
                  </div>
                )}
              </div>
            );
          })
        )}
      </div>
    </div>
  );
};
