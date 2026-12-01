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

export function getAccessToken(): string | null {
  return accessToken;
}

export function setAccessToken(token: string | null): void {
  accessToken = token;
}

export function setOnAuthLost(cb: (() => void) | null): void {
  onAuthLost = cb;
}

/**
 * Single-flight refresh: multiple concurrent 401 responses share one POST /api/auth/refresh call.
 */
export async function refreshAccessToken(): Promise<string | null> {
  if (inFlightRefresh) {
    return inFlightRefresh;
  }

  inFlightRefresh = (async () => {
    try {
      const res = await fetch('/api/auth/refresh', {
        method: 'POST',
        credentials: 'include',
      });
      if (!res.ok) {
        accessToken = null;
        return null;
      }
      const data = (await res.json()) as { accessToken?: string };
      if (!data.accessToken) {
        accessToken = null;
        return null;
      }
      accessToken = data.accessToken;
      return accessToken;
    } catch {
      accessToken = null;
      return null;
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
  } = {},
): Promise<T> {
  const { method = 'GET', body, skipAuthRefresh = false } = options;

  const exec = async (token: string | null): Promise<Response> => {
    const headers: Record<string, string> = {};
    if (body !== undefined) {
      headers['Content-Type'] = 'application/json';
    }
    if (token) {
      headers.Authorization = `Bearer ${token}`;
    }
    return fetch(url, {
      method,
      headers,
      body: body !== undefined ? JSON.stringify(body) : undefined,
      credentials: 'include',
    });
  };

  let res = await exec(accessToken);

  if (
    res.status === 401 &&
    !skipAuthRefresh &&
    !url.startsWith('/api/auth/login') &&
    !url.startsWith('/api/auth/refresh')
  ) {
    const nextToken = await refreshAccessToken();
    if (nextToken) {
      res = await exec(nextToken);
    } else {
      onAuthLost?.();
    }
  }

  const text = await res.text();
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
