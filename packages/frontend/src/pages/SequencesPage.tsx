import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { useSearchParams } from 'react-router-dom';
import { ApiClientError, apiRequest } from '../api/client';
import type { GroupDto, SequenceDto, SequenceRunDto, SequenceStepDef } from '../api/types';
import { useAuth } from '../context/AuthContext';

const DEFAULT_SEQUENCE_JSON = JSON.stringify(
  {
    name: '会议提醒序列',
    steps: [
      {
        index: 1,
        accountRole: 'admin',
        text: '{event} 将于 {time} 开始，请提前准备',
        delaySeconds: 2,
      },
      {
        index: 2,
        accountRole: 'member',
        text: '提醒：{event} 的资料已上传到 {location}',
        delaySeconds: 2,
      },
    ],
    vars: {
      event: '季度复盘会',
      time: '14:00',
    },
    stepVars: {
      '2': {
        location: '共享盘/第二季度',
      },
    },
  },
  null,
  2,
);

interface PreflightStepResult {
  index: number;
  accountRole: string;
  rawText: string;
  renderedText: string;
  resolvedVars: Record<string, string>;
  varSources: Record<string, string>;
  missingKeys: string[];
}

const PLACEHOLDER_REGEX = /\{([A-Za-z0-9_]+)\}/g;

function extractPlaceholders(text: string): string[] {
  const keys = new Set<string>();
  for (const match of text.matchAll(PLACEHOLDER_REGEX)) {
    if (match[1]) keys.add(match[1]);
  }
  return Array.from(keys);
}

function buildDefaultVarTemplates(seq: SequenceDto): { varsJson: string; stepVarsJson: string } {
  const orderedSteps = [...seq.steps].sort((a, b) => a.index - b.index);
  const varsObj: Record<string, string> = { ...(seq.vars ?? {}) };
  const stepVarsObj: Record<string, Record<string, string>> = {};
  const coveredInStepVars = new Set<string>();

  for (const [stepIdx, overrides] of Object.entries(seq.stepVars ?? {})) {
    stepVarsObj[stepIdx] = { ...overrides };
    for (const [k, v] of Object.entries(overrides)) {
      if (v !== '') {
        coveredInStepVars.add(k);
      }
    }
  }

  const hasSavedStepVars = Object.keys(stepVarsObj).length > 0;

  for (const step of orderedSteps) {
    const keys = extractPlaceholders(step.text);
    for (const key of keys) {
      if (!(key in varsObj) && !coveredInStepVars.has(key)) {
        varsObj[key] = '';
      }
    }
    if (!hasSavedStepVars && keys.length > 0) {
      const stepTemplate: Record<string, string> = {};
      for (const key of keys) {
        stepTemplate[key] = '';
      }
      stepVarsObj[String(step.index)] = stepTemplate;
    }
  }

  return {
    varsJson: JSON.stringify(varsObj, null, 2),
    stepVarsJson: JSON.stringify(stepVarsObj, null, 2),
  };
}

function isPlainObject(val: unknown): val is Record<string, unknown> {
  return val !== null && typeof val === 'object' && !Array.isArray(val);
}

/**
 * Mirrors B1 variable inheritance rules for the pre-flight preview modal.
 */
function computePreflight(
  steps: SequenceStepDef[],
  vars: Record<string, string>,
  stepVars: Record<string, Record<string, string>>,
): {
  rows: PreflightStepResult[];
  firstError: { stepIndex: number; key: string } | null;
} {
  const orderedSteps = [...steps].sort((a, b) => a.index - b.index);
  const currentValues = new Map<string, string>();
  const currentSources = new Map<string, string>();

  for (const [k, v] of Object.entries(vars)) {
    // B1: empty string "" in vars is treated as NOT provided
    if (v !== '') {
      currentValues.set(k, v);
      currentSources.set(k, 'default');
    }
  }

  let firstError: { stepIndex: number; key: string } | null = null;
  const rows: PreflightStepResult[] = [];

  for (const step of orderedSteps) {
    const overrides = Object.prototype.hasOwnProperty.call(stepVars, String(step.index))
      ? stepVars[String(step.index)]
      : undefined;
    if (overrides) {
      for (const [k, v] of Object.entries(overrides)) {
        // B1: empty string "" in stepVars means do not change for this step
        if (v !== '') {
          currentValues.set(k, v);
          currentSources.set(k, `step:${step.index}`);
        }
      }
    }

    const keys = extractPlaceholders(step.text);
    const resolvedVars: Record<string, string> = {};
    const varSources: Record<string, string> = {};
    const missingKeys: string[] = [];

    for (const key of keys) {
      const val = currentValues.get(key);
      if (val !== undefined && val !== '') {
        resolvedVars[key] = val;
        varSources[key] = currentSources.get(key) ?? 'default';
      } else {
        missingKeys.push(key);
        if (!firstError) {
          firstError = { stepIndex: step.index, key };
        }
      }
    }

    const renderedText = step.text.replace(PLACEHOLDER_REGEX, (full, key: string) =>
      Object.prototype.hasOwnProperty.call(resolvedVars, key) ? resolvedVars[key] : full,
    );

    rows.push({
      index: step.index,
      accountRole: step.accountRole,
      rawText: step.text,
      renderedText,
      resolvedVars,
      varSources,
      missingKeys,
    });
  }

  return { rows, firstError };
}

export const SequencesPage: React.FC = () => {
  const { isAdmin, subscribeWs } = useAuth();
  const [searchParams] = useSearchParams();

  const [groups, setGroups] = useState<GroupDto[]>([]);
  const [sequences, setSequences] = useState<SequenceDto[]>([]);
  const [selectedGroupId, setSelectedGroupId] = useState(searchParams.get('groupId') ?? '');
  const [selectedSeqId, setSelectedSeqId] = useState('');

  // Create sequence JSON
  const [newSeqJson, setNewSeqJson] = useState(DEFAULT_SEQUENCE_JSON);
  const [showCreateSeq, setShowCreateSeq] = useState(false);
  const [creatingSeq, setCreatingSeq] = useState(false);
  const creatingSeqRef = useRef(false);

  // Vars & StepVars JSON inputs (synced per selected sequence)
  const [varsJson, setVarsJson] = useState('{}');
  const [stepVarsJson, setStepVarsJson] = useState('{}');
  const varDraftsRef = useRef<Record<string, { varsJson: string; stepVarsJson: string }>>({});

  // Preflight modal
  const [showPreflight, setShowPreflight] = useState(false);
  const [parseError, setParseError] = useState<string | null>(null);
  const [serverError, setServerError] = useState<{
    code: string;
    message: string;
    stepIndex?: number;
    key?: string;
  } | null>(null);

  // Active sequence run
  const [runId, setRunId] = useState<string | null>(null);
  const [runDetail, setRunDetail] = useState<SequenceRunDto | null>(null);
  const [starting, setStarting] = useState(false);
  const startingRef = useRef(false);

  const loadBase = useCallback(async () => {
    try {
      const [gList, sList] = await Promise.all([
        apiRequest<GroupDto[]>('/api/groups').catch(() => [] as GroupDto[]),
        apiRequest<SequenceDto[]>('/api/sequences').catch(() => [] as SequenceDto[]),
      ]);
      setGroups(gList);
      setSequences(sList);
      setSelectedGroupId((prev) => prev || gList[0]?.id || '');
      setSelectedSeqId((prev) =>
        prev && sList.some((s) => s.id === prev) ? prev : (sList[0]?.id ?? ''),
      );
    } catch {
      // Handled per request
    }
  }, []);

  useEffect(() => {
    void loadBase();
  }, [loadBase]);

  const loadRun = useCallback(async (id: string) => {
    try {
      const data = await apiRequest<SequenceRunDto>(
        `/api/sequence-runs/${encodeURIComponent(id)}`,
      );
      setRunDetail(data);
    } catch {
      // Ignore transient
    }
  }, []);

  // Hydrate active sequence run when selecting a group that already has a running sequence
  useEffect(() => {
    const g = groups.find((item) => item.id === selectedGroupId);
    if (g?.activeSequenceRunId) {
      setRunId(g.activeSequenceRunId);
    }
  }, [groups, selectedGroupId]);

  const isTerminalRun =
    runDetail?.status === 'finished' ||
    runDetail?.status === 'failed' ||
    runDetail?.status === 'stopped';

  useEffect(() => {
    if (!runId) return;
    let cancelled = false;
    let timer: number | null = null;
    void loadRun(runId);

    const unsubscribe = subscribeWs((frame) => {
      if (frame.type === 'sequence_run') {
        const p = frame.payload as { runId?: string };
        if (!p.runId || p.runId === runId) {
          void loadRun(runId);
        }
      }
    });

    const schedulePoll = () => {
      if (cancelled || isTerminalRun) return;
      timer = window.setTimeout(async () => {
        await loadRun(runId);
        schedulePoll();
      }, 1500);
    };
    schedulePoll();

    return () => {
      cancelled = true;
      unsubscribe();
      if (timer !== null) window.clearTimeout(timer);
    };
  }, [runId, isTerminalRun, loadRun, subscribeWs]);

  const selectedSequence = useMemo(
    () => sequences.find((s) => s.id === selectedSeqId) ?? null,
    [sequences, selectedSeqId],
  );

  // Sync vars / stepVars templates whenever the selected sequence changes
  useEffect(() => {
    setParseError(null);
    setServerError(null);
    if (!selectedSequence) {
      setVarsJson('{}');
      setStepVarsJson('{}');
      return;
    }
    const existing = varDraftsRef.current[selectedSequence.id];
    if (existing) {
      setVarsJson(existing.varsJson);
      setStepVarsJson(existing.stepVarsJson);
      return;
    }
    const defaults = buildDefaultVarTemplates(selectedSequence);
    varDraftsRef.current[selectedSequence.id] = defaults;
    setVarsJson(defaults.varsJson);
    setStepVarsJson(defaults.stepVarsJson);
  }, [selectedSequence]);

  const handleVarsChange = (value: string) => {
    setVarsJson(value);
    if (selectedSeqId) {
      varDraftsRef.current[selectedSeqId] = {
        varsJson: value,
        stepVarsJson,
      };
    }
  };

  const handleStepVarsChange = (value: string) => {
    setStepVarsJson(value);
    if (selectedSeqId) {
      varDraftsRef.current[selectedSeqId] = {
        varsJson,
        stepVarsJson: value,
      };
    }
  };

  const parsedVars = useMemo(() => {
    try {
      const rawVars: unknown = JSON.parse(varsJson || '{}');
      if (!isPlainObject(rawVars)) {
        return { ok: false as const, error: 'vars 必须是 JSON 对象（例如 {"event": "周会"}）' };
      }
      const v: Record<string, string> = {};
      for (const [k, val] of Object.entries(rawVars)) {
        if (typeof val !== 'string') {
          return { ok: false as const, error: `vars["${k}"] 的值必须是字符串` };
        }
        v[k] = val;
      }

      const rawStepVars: unknown = JSON.parse(stepVarsJson || '{}');
      if (!isPlainObject(rawStepVars)) {
        return {
          ok: false as const,
          error: 'stepVars 必须是 JSON 对象（例如 {"2": {"location": "共享盘"}}）',
        };
      }
      const sv: Record<string, Record<string, string>> = {};
      for (const [stepIdx, overrides] of Object.entries(rawStepVars)) {
        if (!isPlainObject(overrides)) {
          return { ok: false as const, error: `stepVars["${stepIdx}"] 必须是 JSON 对象` };
        }
        const stepObj: Record<string, string> = {};
        for (const [k, val] of Object.entries(overrides)) {
          if (typeof val !== 'string') {
            return { ok: false as const, error: `stepVars["${stepIdx}"]["${k}"] 的值必须是字符串` };
          }
          stepObj[k] = val;
        }
        sv[stepIdx] = stepObj;
      }

      return { ok: true as const, vars: v, stepVars: sv };
    } catch (err) {
      return {
        ok: false as const,
        error: err instanceof Error ? err.message : 'JSON 解析失败',
      };
    }
  }, [varsJson, stepVarsJson]);

  const preflight = useMemo(() => {
    if (!selectedSequence || !parsedVars.ok) return null;
    return computePreflight(selectedSequence.steps, parsedVars.vars, parsedVars.stepVars);
  }, [selectedSequence, parsedVars]);

  const handleCreateSequence = async (e: React.FormEvent) => {
    e.preventDefault();
    if (creatingSeqRef.current) return;
    creatingSeqRef.current = true;
    setParseError(null);
    setCreatingSeq(true);
    try {
      const parsed: unknown = JSON.parse(newSeqJson);
      if (!isPlainObject(parsed)) {
        setParseError('序列定义必须是 JSON 对象');
        return;
      }
      const trimmedName = typeof parsed.name === 'string' ? parsed.name.trim() : '';
      if (trimmedName && sequences.some((s) => s.name.trim() === trimmedName)) {
        setParseError(`已存在同名序列「${trimmedName}」，请修改名称后再保存`);
        return;
      }
      const created = await apiRequest<{ id: string }>('/api/sequences', {
        method: 'POST',
        body: { ...parsed, name: trimmedName },
      });
      setShowCreateSeq(false);
      await loadBase();
      setSelectedSeqId(created.id);
    } catch (err) {
      if (err instanceof ApiClientError && err.code === 'SEQUENCE_NAME_EXISTS') {
        setParseError('已存在同名序列，请修改名称后再保存');
      } else {
        setParseError(
          err instanceof ApiClientError
            ? `${err.code}: ${err.message}`
            : err instanceof Error
              ? err.message
              : '创建序列失败',
        );
      }
    } finally {
      creatingSeqRef.current = false;
      setCreatingSeq(false);
    }
  };

  const handleOpenPreflight = () => {
    setServerError(null);
    if (!parsedVars.ok) {
      setParseError(parsedVars.error);
      return;
    }
    setParseError(null);
    setShowPreflight(true);
  };

  const handleStartRun = async () => {
    if (!selectedGroupId || !selectedSeqId || !parsedVars.ok || startingRef.current) return;
    startingRef.current = true;
    setStarting(true);
    setServerError(null);
    try {
      const res = await apiRequest<{ runId: string }>(
        `/api/groups/${encodeURIComponent(selectedGroupId)}/sequence-runs`,
        {
          method: 'POST',
          body: {
            sequenceId: selectedSeqId,
            vars: parsedVars.vars,
            stepVars: parsedVars.stepVars,
          },
        },
      );
      setRunId(res.runId);
      setShowPreflight(false);
    } catch (err) {
      if (err instanceof ApiClientError) {
        setServerError({
          code: err.code,
          message: err.message,
          stepIndex:
            typeof err.details.stepIndex === 'number' ? err.details.stepIndex : undefined,
          key: typeof err.details.key === 'string' ? err.details.key : undefined,
        });
      } else {
        setServerError({ code: 'ERROR', message: '启动序列失败' });
      }
    } finally {
      startingRef.current = false;
      setStarting(false);
    }
  };

  return (
    <div className="space-y-6">
      <div className="flex items-center justify-between">
        <div>
          <h1 className="text-lg font-semibold text-slate-900">定时序列管理与运行</h1>
          <p className="text-sm text-slate-500">
            选择序列并填写 vars / stepVars，通过预检弹窗确认每步变量取值与来源后启动。
          </p>
        </div>
        {isAdmin && (
          <button
            type="button"
            onClick={() => setShowCreateSeq((v) => !v)}
            className="px-3 py-1.5 rounded-lg bg-slate-900 text-white text-sm font-medium hover:bg-slate-800 cursor-pointer"
          >
            {showCreateSeq ? '收起新建表单' : '新建序列'}
          </button>
        )}
      </div>

      {showCreateSeq && isAdmin && (
        <form
          onSubmit={handleCreateSequence}
          className="bg-white rounded-xl border border-slate-200 p-4 space-y-3"
        >
          <div className="text-sm font-semibold text-slate-900">
            新建定时序列 (JSON，支持 vars / stepVars)
          </div>
          <textarea
            value={newSeqJson}
            onChange={(e) => setNewSeqJson(e.target.value)}
            rows={10}
            className="w-full p-3 font-mono text-xs border border-slate-300 rounded-lg"
          />
          <div className="flex justify-end gap-2">
            <button
              type="submit"
              disabled={creatingSeq}
              className="px-4 py-1.5 rounded-lg bg-indigo-600 text-white text-xs font-medium hover:bg-indigo-700 disabled:opacity-50 cursor-pointer"
            >
              {creatingSeq ? '保存中...' : '保存序列'}
            </button>
          </div>
        </form>
      )}

      {parseError && (
        <div className="p-3 rounded-lg bg-red-50 border border-red-200 text-red-700 text-sm">
          {parseError}
        </div>
      )}

      {serverError && (
        <div className="p-4 rounded-lg bg-red-50 border border-red-300 text-red-800 text-sm">
          <div className="font-semibold">
            启动失败：{serverError.code} — {serverError.message}
          </div>
          {serverError.stepIndex !== undefined && serverError.key && (
            <div className="mt-1 font-mono text-xs">
              未解析占位符定位：stepIndex = {serverError.stepIndex}，key = {serverError.key}
            </div>
          )}
        </div>
      )}

      <div className="grid grid-cols-12 gap-6">
        {/* Left: Configuration */}
        <div className="col-span-6 bg-white rounded-xl border border-slate-200 p-5 space-y-4">
          <h2 className="text-sm font-semibold text-slate-900">启动配置</h2>

          <div className="grid grid-cols-2 gap-3">
            <div>
              <label className="block text-xs font-medium text-slate-700 mb-1">目标群组</label>
              <select
                value={selectedGroupId}
                onChange={(e) => setSelectedGroupId(e.target.value)}
                className="w-full px-3 py-2 border border-slate-300 rounded-lg text-sm"
              >
                <option value="">请选择群组...</option>
                {groups.map((g) => (
                  <option key={g.id} value={g.id}>
                    {g.id} ({g.status})
                  </option>
                ))}
              </select>
            </div>
            <div>
              <label className="block text-xs font-medium text-slate-700 mb-1">选择序列</label>
              <select
                value={selectedSeqId}
                onChange={(e) => setSelectedSeqId(e.target.value)}
                className="w-full px-3 py-2 border border-slate-300 rounded-lg text-sm"
              >
                <option value="">请选择序列...</option>
                {sequences.map((s) => (
                  <option key={s.id} value={s.id}>
                    {s.name} ({s.steps.length} 步)
                  </option>
                ))}
              </select>
            </div>
          </div>

          <div>
            <label className="block text-xs font-medium text-slate-700 mb-1">
              vars (JSON，空字符串视作未提供)
            </label>
            <textarea
              value={varsJson}
              onChange={(e) => handleVarsChange(e.target.value)}
              rows={4}
              className="w-full p-2.5 font-mono text-xs border border-slate-300 rounded-lg"
            />
          </div>

          <div>
            <label className="block text-xs font-medium text-slate-700 mb-1">
              stepVars (JSON，按步覆盖，空字符串表示该步不改)
            </label>
            <textarea
              value={stepVarsJson}
              onChange={(e) => handleStepVarsChange(e.target.value)}
              rows={4}
              className="w-full p-2.5 font-mono text-xs border border-slate-300 rounded-lg"
            />
          </div>

          {isAdmin && (
            <div className="flex justify-end">
              <button
                type="button"
                disabled={!selectedGroupId || !selectedSeqId}
                onClick={handleOpenPreflight}
                className="px-4 py-2 rounded-lg bg-slate-900 text-white text-sm font-medium hover:bg-slate-800 disabled:opacity-50 cursor-pointer"
              >
                预检并启动
              </button>
            </div>
          )}
        </div>

        {/* Right: Active Sequence Run Progress */}
        <div className="col-span-6 bg-white rounded-xl border border-slate-200 p-5 space-y-4">
          <div className="flex items-center justify-between">
            <h2 className="text-sm font-semibold text-slate-900">序列运行进度</h2>
            {runDetail && (
              <span className="px-2.5 py-0.5 rounded-full text-xs font-semibold bg-indigo-100 text-indigo-700">
                {runDetail.status} (当前步: {runDetail.currentStepIndex})
              </span>
            )}
          </div>

          {!runDetail ? (
            <div className="text-xs text-slate-400 py-10 text-center">
              启动序列后在此实时显示每步进度、排期与变量来源。
            </div>
          ) : (
            <div className="space-y-2.5">
              {runDetail.steps.map((st) => (
                <div
                  key={st.index}
                  className="p-3 rounded-lg border border-slate-200 bg-slate-50/70 text-xs space-y-1"
                >
                  <div className="flex items-center justify-between">
                    <span className="font-semibold text-slate-900">步骤 #{st.index}</span>
                    <span
                      className={`px-2 py-0.5 rounded font-medium ${
                        st.status === 'sent'
                          ? 'bg-emerald-100 text-emerald-700'
                          : st.status === 'accepted'
                            ? 'bg-blue-100 text-blue-700'
                            : st.status === 'skipped'
                              ? 'bg-amber-100 text-amber-800'
                              : st.status === 'failed'
                                ? 'bg-red-100 text-red-700'
                                : 'bg-slate-200 text-slate-700'
                      }`}
                    >
                      {st.status}
                    </span>
                  </div>
                  <div className="text-slate-500 font-mono">
                    scheduledAt: {st.scheduledAt ?? '—'} · sentAt: {st.sentAt ?? '—'}
                  </div>
                  {Object.keys(st.resolvedVars).length > 0 && (
                    <div className="flex flex-wrap gap-1.5 pt-1">
                      {Object.entries(st.resolvedVars).map(([k, v]) => (
                        <span
                          key={k}
                          className="px-2 py-0.5 rounded bg-white border border-slate-200 font-mono text-[11px]"
                        >
                          {k}={v}{' '}
                          <span className="text-indigo-600">({st.varSources[k]})</span>
                        </span>
                      ))}
                    </div>
                  )}
                </div>
              ))}
            </div>
          )}
        </div>
      </div>

      {/* Pre-flight Preview Modal */}
      {showPreflight && preflight && (
        <div className="fixed inset-0 z-30 bg-black/40 flex items-center justify-center p-4">
          <div className="bg-white rounded-xl max-w-2xl w-full p-6 shadow-xl border border-slate-200 space-y-4 max-h-[85vh] overflow-y-auto">
            <div>
              <h3 className="text-base font-semibold text-slate-900">序列启动预检</h3>
              <p className="text-xs text-slate-500 mt-0.5">
                核对每一步每个占位符的最终取值与来源（default / step:&lt;index&gt;）。
              </p>
            </div>

            {preflight.firstError && (
              <div className="p-3 rounded-lg bg-red-50 border border-red-300 text-red-800 text-xs">
                <div className="font-semibold">预检未通过 (UNRESOLVED_PLACEHOLDER)</div>
                <div className="font-mono mt-1">
                  stepIndex = {preflight.firstError.stepIndex}，key = {preflight.firstError.key}
                </div>
              </div>
            )}

            <div className="space-y-3">
              {preflight.rows.map((row) => (
                <div
                  key={row.index}
                  className={`p-3 rounded-lg border text-xs space-y-2 ${
                    row.missingKeys.length > 0
                      ? 'bg-red-50/50 border-red-300'
                      : 'bg-slate-50 border-slate-200'
                  }`}
                >
                  <div className="flex items-center justify-between">
                    <span className="font-semibold text-slate-900">
                      第 {row.index} 步 ({row.accountRole})
                    </span>
                    {row.missingKeys.length > 0 && (
                      <span className="text-red-700 font-mono font-semibold">
                        缺失: {row.missingKeys.join(', ')}
                      </span>
                    )}
                  </div>
                  <div className="text-slate-800">{row.renderedText}</div>
                  <div className="flex flex-wrap gap-1.5">
                    {Object.entries(row.resolvedVars).map(([k, v]) => (
                      <span
                        key={k}
                        className="px-2 py-0.5 rounded bg-white border border-slate-200 font-mono text-[11px]"
                      >
                        {k} = &quot;{v}&quot;{' '}
                        <span className="text-indigo-600">[{row.varSources[k]}]</span>
                      </span>
                    ))}
                  </div>
                </div>
              ))}
            </div>

            <div className="flex justify-end gap-2 pt-2">
              <button
                type="button"
                onClick={() => setShowPreflight(false)}
                className="px-3 py-1.5 rounded-lg border border-slate-300 text-sm text-slate-700 cursor-pointer"
              >
                取消
              </button>
              <button
                type="button"
                disabled={starting || Boolean(preflight.firstError)}
                onClick={() => void handleStartRun()}
                className="px-4 py-1.5 rounded-lg bg-slate-900 text-white text-sm font-medium hover:bg-slate-800 disabled:opacity-50 cursor-pointer"
              >
                {starting ? '启动中...' : '确认启动'}
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
};
