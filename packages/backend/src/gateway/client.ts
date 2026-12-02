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
      // F6: Transport/socket errors where no HTTP response was received have UNKNOWN outcome;
      // treat as NETWORK_TIMEOUT (never blindly re-send without by-client-id verification).
      throw new GatewayError(
        504,
        'NETWORK_TIMEOUT',
        err instanceof Error ? err.message : 'Gateway transport error (outcome unknown)',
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

  async createGroup(creatorAccountId: string, idempotencyKey?: string): Promise<{ groupId: string }> {
    return this.requestJson<{ groupId: string }>('POST', '/groups', {
      creatorAccountId,
      ...(idempotencyKey ? { idempotencyKey } : {}),
    });
  }

  async createInvite(gatewayGroupId: string): Promise<{ inviteLink: string; readyAfterMs: number }> {
    return this.requestJson<{ inviteLink: string; readyAfterMs: number }>(
      'POST',
      `/groups/${encodeURIComponent(gatewayGroupId)}/invite`,
    );
  }

  async joinGroup(
    gatewayGroupId: string,
    params: { accountId: string; inviteLink: string },
  ): Promise<{ accepted: boolean }> {
    return this.requestJson<{ accepted: boolean }>(
      'POST',
      `/groups/${encodeURIComponent(gatewayGroupId)}/join`,
      params,
    );
  }

  async promoteMember(
    gatewayGroupId: string,
    params: { byAccountId: string; accountId: string },
  ): Promise<void> {
    await this.requestJson('POST', `/groups/${encodeURIComponent(gatewayGroupId)}/promote`, params);
  }

  async kickMember(
    gatewayGroupId: string,
    params: { byAccountId: string; targetPlatformUserId: string },
  ): Promise<{ kicked: boolean }> {
    return this.requestJson<{ kicked: boolean }>(
      'POST',
      `/groups/${encodeURIComponent(gatewayGroupId)}/kick`,
      params,
      10_000,
    );
  }

  async leaveGroup(gatewayGroupId: string, accountId: string): Promise<void> {
    await this.requestJson('POST', `/groups/${encodeURIComponent(gatewayGroupId)}/leave`, {
      accountId,
    });
  }

  async getGroupMembers(gatewayGroupId: string): Promise<Array<{ platformUserId: string }>> {
    return this.requestJson<Array<{ platformUserId: string }>>(
      'GET',
      `/groups/${encodeURIComponent(gatewayGroupId)}/members`,
    );
  }

  async sendMessage(
    gatewayGroupId: string,
    params: { accountId: string; clientMsgId: string; text: string },
  ): Promise<{ accepted: boolean }> {
    // F6: Keep send timeout strictly below orphan-reconcile threshold & 5s SLA
    return this.requestJson<{ accepted: boolean }>(
      'POST',
      `/groups/${encodeURIComponent(gatewayGroupId)}/send`,
      params,
      3_000,
    );
  }

  async getMessageByClientId(
    gatewayGroupId: string,
    clientMsgId: string,
  ): Promise<{ msgId: string; sentAt: string } | null> {
    try {
      return await this.requestJson<{ msgId: string; sentAt: string }>(
        'GET',
        `/groups/${encodeURIComponent(gatewayGroupId)}/messages/by-client-id/${encodeURIComponent(clientMsgId)}`,
        undefined,
        5_000,
      );
    } catch (err) {
      if (err instanceof GatewayError && err.status === 404) {
        return null;
      }
      throw err;
    }
  }
}
