export class GatewayError extends Error {
  readonly status: number;
  readonly code: string;
  readonly retryAfterSeconds?: number;

  constructor(status: number, code: string, message: string, retryAfterSeconds?: number) {
    super(message);
    this.name = 'GatewayError';
    this.status = status;
    this.code = code;
    this.retryAfterSeconds = retryAfterSeconds;
  }
}

export class GatewayClient {
  private readonly baseUrl: string;

  constructor(baseUrl: string) {
    this.baseUrl = baseUrl.replace(/\/+$/, '');
  }

  getBaseUrl(): string {
    return this.baseUrl;
  }

  async requestJson<T>(
    method: string,
    path: string,
    body?: unknown,
    timeoutMs = 15_000,
  ): Promise<T> {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), timeoutMs);
    try {
      const res = await fetch(`${this.baseUrl}${path}`, {
        method,
        headers: body !== undefined ? { 'Content-Type': 'application/json' } : undefined,
        body: body !== undefined ? JSON.stringify(body) : undefined,
        signal: controller.signal,
      });

      const text = await res.text();
      let parsed: Record<string, unknown> | null = null;
      if (text) {
        try {
          parsed = JSON.parse(text) as Record<string, unknown>;
        } catch {
          parsed = null;
        }
      }

      if (!res.ok) {
        const code =
          typeof parsed?.code === 'string'
            ? parsed.code
            : res.status === 504
              ? 'NETWORK_TIMEOUT'
              : res.status === 503
                ? 'SERVICE_UNAVAILABLE'
                : `HTTP_${res.status}`;
        const message =
          typeof parsed?.message === 'string' ? parsed.message : text || res.statusText;
        const retryAfterSeconds =
          typeof parsed?.retryAfterSeconds === 'number' ? parsed.retryAfterSeconds : undefined;
        throw new GatewayError(res.status, code, message, retryAfterSeconds);
      }

      return (parsed ?? {}) as T;
    } catch (err) {
      if (err instanceof GatewayError) {
        throw err;
      }
      if (err instanceof Error && err.name === 'AbortError') {
        throw new GatewayError(504, 'NETWORK_TIMEOUT', 'Gateway request timed out');
      }
      throw new GatewayError(
        503,
        'SERVICE_UNAVAILABLE',
        err instanceof Error ? err.message : 'Gateway request failed',
      );
    } finally {
      clearTimeout(timer);
    }
  }

  async connectAccount(accountId: string): Promise<{ platformUserId: string }> {
    return this.requestJson<{ platformUserId: string }>(
      'POST',
      `/accounts/${encodeURIComponent(accountId)}/connect`,
    );
  }

  async disconnectAccount(accountId: string): Promise<void> {
    await this.requestJson('POST', `/accounts/${encodeURIComponent(accountId)}/disconnect`);
  }
}
