import type { ApiErrorBody } from '@kapibala/shared';

export class ApiClientError extends Error {
  readonly status: number;
  readonly code: string;
  readonly requestId: string;
  readonly details: Record<string, unknown>;

  constructor(status: number, body: ApiErrorBody['error']) {
    super(body.message || body.code);
    this.name = 'ApiClientError';
    this.status = status;
    this.code = body.code;
    this.requestId = body.requestId;
    const { code: _c, message: _m, requestId: _r, ...rest } = body;
    this.details = rest;
  }
}

let accessToken: string | null = null;
let inFlightRefresh: Promise<string | null> | null = null;
let onAuthLost: (() => void) | null = null;

// F12: Cross-tab token synchronization so sibling tabs don't race POST /api/auth/refresh
const authChannel: BroadcastChannel | null =
  typeof BroadcastChannel !== 'undefined' ? new BroadcastChannel('kapibala-auth') : null;

if (authChannel) {
  authChannel.onmessage = (ev: MessageEvent) => {
    const data = ev.data as { type?: string; token?: string | null } | null;
    if (data?.type === 'token_updated') {
      accessToken = data.token ?? null;
      if (accessToken === null) {
        onAuthLost?.();
      }
    }
  };
}

function broadcastToken(token: string | null): void {
  try {
    authChannel?.postMessage({ type: 'token_updated', token });
  } catch {
    // Ignore closed channel
  }
}

export function getAccessToken(): string | null {
  return accessToken;
}

export function setAccessToken(token: string | null): void {
  accessToken = token;
  broadcastToken(token);
}

export function setOnAuthLost(cb: (() => void) | null): void {
  onAuthLost = cb;
}

async function fetchTextWithTimeout(
  input: string,
  init: RequestInit,
  timeoutMs: number,
): Promise<{ res: Response; text: string }> {
  const controller = new AbortController();
  let timer: number | undefined;
  const timeoutPromise = new Promise<never>((_, reject) => {
    timer = window.setTimeout(() => {
      controller.abort();
      reject(
        new ApiClientError(408, {
          code: 'REQUEST_TIMEOUT',
          message: '请求超时，请检查网络或后端服务后重试',
          requestId: '',
        }),
      );
    }, timeoutMs);
  });

  const work = (async () => {
    const res = await fetch(input, { ...init, signal: controller.signal });
    const text = await res.text();
    return { res, text };
  })();
  // Prevent unhandled rejection if `work` rejects with AbortError after timeoutPromise wins
  work.catch(() => {});

  try {
    return await Promise.race([work, timeoutPromise]);
  } catch (err) {
    if (err instanceof ApiClientError) {
      throw err;
    }
    if (err instanceof DOMException && err.name === 'AbortError') {
      throw new ApiClientError(408, {
        code: 'REQUEST_TIMEOUT',
        message: '请求超时，请检查网络或后端服务后重试',
        requestId: '',
      });
    }
    throw err;
  } finally {
    if (timer !== undefined) {
      window.clearTimeout(timer);
    }
  }
}

/**
 * Single-flight refresh across both concurrent in-tab requests AND sibling tabs (via Web Locks API +
 * BroadcastChannel) so two tabs restoring/refreshing simultaneously never double-rotate the cookie.
 */
export async function refreshAccessToken(): Promise<string | null> {
  if (inFlightRefresh) {
    return inFlightRefresh;
  }

  const tokenBeforeRefresh = accessToken;

  const doRefresh = async (): Promise<string | null> => {
    // If a sibling tab already refreshed and broadcast a newer token while we waited for the lock, reuse it!
    if (accessToken && accessToken !== tokenBeforeRefresh) {
      return accessToken;
    }
    try {
      const { res, text } = await fetchTextWithTimeout(
        '/api/auth/refresh',
        {
          method: 'POST',
          credentials: 'include',
        },
        10_000,
      );
      if (!res.ok) {
        if (accessToken && accessToken !== tokenBeforeRefresh) {
          return accessToken;
        }
        accessToken = null;
        broadcastToken(null);
        return null;
      }
      const data = (text ? JSON.parse(text) : {}) as { accessToken?: string };
      if (!data.accessToken) {
        accessToken = null;
        broadcastToken(null);
        return null;
      }
      accessToken = data.accessToken;
      broadcastToken(accessToken);
      return accessToken;
    } catch {
      accessToken = null;
      broadcastToken(null);
      return null;
    }
  };

  inFlightRefresh = (async () => {
    try {
      if (typeof navigator !== 'undefined' && navigator.locks?.request) {
        return await navigator.locks.request('kapibala-auth-refresh', doRefresh);
      }
      return await doRefresh();
    } finally {
      inFlightRefresh = null;
    }
  })();

  return inFlightRefresh;
}

export async function apiRequest<T>(
  url: string,
  options: {
    method?: string;
    body?: unknown;
    skipAuthRefresh?: boolean;
    timeoutMs?: number;
  } = {},
): Promise<T> {
  const { method = 'GET', body, skipAuthRefresh = false, timeoutMs = 15_000 } = options;

  const exec = async (token: string | null): Promise<{ res: Response; text: string }> => {
    const headers: Record<string, string> = {};
    if (body !== undefined) {
      headers['Content-Type'] = 'application/json';
    }
    if (token) {
      headers.Authorization = `Bearer ${token}`;
    }
    return fetchTextWithTimeout(
      url,
      {
        method,
        headers,
        body: body !== undefined ? JSON.stringify(body) : undefined,
        credentials: 'include',
      },
      timeoutMs,
    );
  };

  const usedToken = accessToken;
  let { res, text } = await exec(usedToken);

  if (
    res.status === 401 &&
    !skipAuthRefresh &&
    !url.startsWith('/api/auth/login') &&
    !url.startsWith('/api/auth/refresh')
  ) {
    // F12: If another request/tab already rotated accessToken while we were in flight, retry with it first
    const nextToken =
      accessToken && accessToken !== usedToken ? accessToken : await refreshAccessToken();
    if (nextToken) {
      ({ res, text } = await exec(nextToken));
    } else {
      onAuthLost?.();
    }
  }

  let parsed: unknown = null;
  if (text) {
    try {
      parsed = JSON.parse(text);
    } catch {
      parsed = null;
    }
  }

  if (!res.ok) {
    const errObj =
      parsed && typeof parsed === 'object' && 'error' in parsed
        ? (parsed as ApiErrorBody).error
        : {
            code: `HTTP_${res.status}`,
            message: text || res.statusText || 'Request failed',
            requestId: '',
          };
    throw new ApiClientError(res.status, errObj);
  }

  return parsed as T;
}
