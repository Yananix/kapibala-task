import type { IncomingMessage } from 'node:http';
import type { Duplex } from 'node:stream';
import type { WsEventFrame, WsEventType } from '@kapibala/shared';
import type { FastifyInstance } from 'fastify';
import type pg from 'pg';
import { WebSocket, WebSocketServer } from 'ws';
import { z } from 'zod';
import type { AuthService } from '../auth/auth-service.js';
import type { EventBus } from '../events/event-bus.js';

const AuthMessageSchema = z.object({
  type: z.literal('auth'),
  accessToken: z.string().min(1),
  sinceSeq: z.number().int().min(0).optional(),
});

interface ClientState {
  ws: WebSocket;
  authenticated: boolean;
  replaying: boolean;
  sessionId: string | null;
  expMs: number;
  lastSentSeq: number;
  sentSeqs: Set<number>;
  buffer: WsEventFrame[];
}

export function registerWebSocketServer(options: {
  app: FastifyInstance;
  pool: pg.Pool;
  authService: AuthService;
  eventBus: EventBus;
}): void {
  const { app, pool, authService, eventBus } = options;
  const wss = new WebSocketServer({ noServer: true });
  const clients = new Set<ClientState>();
  let dbHighWaterSeq: number | null = null;
  let pollingEvents = false;

  async function getMaxSeq(): Promise<number> {
    const res = await pool.query<{ max_seq: string }>(
      'SELECT COALESCE(MAX(seq), 0) AS max_seq FROM system_events',
    );
    return Number(res.rows[0]?.max_seq ?? 0);
  }

  function sendJson(ws: WebSocket, data: unknown): void {
    if (ws.readyState === WebSocket.OPEN) {
      ws.send(JSON.stringify(data));
    }
  }

  function trackAndSend(state: ClientState, frame: WsEventFrame): void {
    // F9: Ephemeral alerts (seq === 0) pass through immediately without affecting seq cursor
    if (frame.seq === 0) {
      sendJson(state.ws, frame);
      return;
    }
    if (state.sentSeqs.has(frame.seq)) return;
    state.sentSeqs.add(frame.seq);
    if (state.sentSeqs.size > 4096) {
      const oldest = state.sentSeqs.values().next().value;
      if (oldest !== undefined) state.sentSeqs.delete(oldest);
    }
    if (frame.seq > state.lastSentSeq) {
      state.lastSentSeq = frame.seq;
    }
    sendJson(state.ws, frame);
  }

  function deliverToClient(state: ClientState, frame: WsEventFrame): void {
    if (!state.authenticated) return;
    if (state.replaying) {
      state.buffer.push(frame);
      return;
    }
    trackAndSend(state, frame);
  }

  const unsubscribeBus = eventBus.subscribe((frame) => {
    for (const state of clients) {
      deliverToClient(state, frame);
    }
  });

  // F9: Cross-instance & out-of-order commit poller from persistent `system_events`
  const eventPollTimer = setInterval(async () => {
    if (pollingEvents) return;
    let hasAuthenticated = false;
    for (const c of clients) {
      if (c.authenticated) {
        hasAuthenticated = true;
        break;
      }
    }
    if (!hasAuthenticated) return;

    pollingEvents = true;
    try {
      if (dbHighWaterSeq === null) {
        dbHighWaterSeq = await getMaxSeq();
      }
      const lookbackFloor = Math.max(0, dbHighWaterSeq - 100);
      const res = await pool.query<{
        seq: string;
        type: WsEventType;
        payload: Record<string, unknown>;
      }>(
        `SELECT seq, type, payload
         FROM system_events
         WHERE seq > $1
            OR (seq > $2 AND created_at >= NOW() - INTERVAL '3 seconds')
         ORDER BY seq ASC
         LIMIT 500`,
        [dbHighWaterSeq, lookbackFloor],
      );
      for (const row of res.rows) {
        const seq = Number(row.seq);
        if (seq > dbHighWaterSeq) {
          dbHighWaterSeq = seq;
        }
        const frame: WsEventFrame = { seq, type: row.type, payload: row.payload };
        for (const state of clients) {
          deliverToClient(state, frame);
        }
      }
    } catch {
      // Ignore transient DB errors during periodic event poll
    } finally {
      pollingEvents = false;
    }
  }, 150);

  // F12: Immediately terminate WS connections belonging to a revoked/logged-out session
  const unsubscribeRevoked = authService.onSessionRevoked((revokedSessionId) => {
    for (const state of clients) {
      if (state.authenticated && state.sessionId === revokedSessionId) {
        state.ws.close(4001, 'Session revoked');
      }
    }
  });

  // F12: Periodically enforce access token expiry and cross-instance session revocation
  const sessionCheckTimer = setInterval(async () => {
    const now = Date.now();
    const activeSessionIds = new Set<string>();
    for (const state of clients) {
      if (!state.authenticated || !state.sessionId) continue;
      if (state.expMs > 0 && state.expMs <= now) {
        state.ws.close(4001, 'Token expired');
        continue;
      }
      activeSessionIds.add(state.sessionId);
    }
    if (activeSessionIds.size === 0) return;
    try {
      const res = await pool.query<{ id: string }>(
        `SELECT id FROM auth_sessions
         WHERE id = ANY($1::uuid[]) AND revoked_at IS NOT NULL`,
        [Array.from(activeSessionIds)],
      );
      if (res.rows.length > 0) {
        const revoked = new Set(res.rows.map((r) => r.id));
        for (const state of clients) {
          if (state.authenticated && state.sessionId && revoked.has(state.sessionId)) {
            state.ws.close(4001, 'Session revoked');
          }
        }
      }
    } catch {
      // Ignore transient DB errors during periodic check
    }
  }, 2000);

  wss.on('connection', (ws) => {
    const state: ClientState = {
      ws,
      authenticated: false,
      replaying: false,
      sessionId: null,
      expMs: 0,
      lastSentSeq: 0,
      sentSeqs: new Set<number>(),
      buffer: [],
    };
    clients.add(state);

    const authTimeout = setTimeout(() => {
      if (!state.authenticated) {
        sendJson(ws, { type: 'auth', success: false });
        ws.close(4001, 'Auth timeout');
      }
    }, 10_000);

    ws.on('message', async (raw) => {
      if (state.authenticated) {
        return;
      }

      let parsedJson: unknown;
      try {
        parsedJson = JSON.parse(raw.toString('utf8'));
      } catch {
        clearTimeout(authTimeout);
        sendJson(ws, { type: 'auth', success: false });
        ws.close(4001, 'Invalid auth payload');
        return;
      }

      const parsed = AuthMessageSchema.safeParse(parsedJson);
      if (!parsed.success) {
        clearTimeout(authTimeout);
        sendJson(ws, { type: 'auth', success: false });
        ws.close(4001, 'Invalid auth message');
        return;
      }

      let authUser;
      try {
        authUser = await authService.verifyAccessTokenActive(parsed.data.accessToken);
      } catch {
        clearTimeout(authTimeout);
        sendJson(ws, { type: 'auth', success: false });
        ws.close(4001, 'Unauthorized');
        return;
      }

      clearTimeout(authTimeout);
      state.authenticated = true;
      state.sessionId = authUser.sessionId;
      state.expMs = authUser.expMs;

      let currentSeq = 0;
      try {
        currentSeq = await getMaxSeq();
        if (dbHighWaterSeq === null) {
          dbHighWaterSeq =
            parsed.data.sinceSeq !== undefined
              ? Math.min(parsed.data.sinceSeq, currentSeq)
              : currentSeq;
        }
      } catch {
        // Fallback if max_seq lookup fails
      }

      if (parsed.data.sinceSeq !== undefined) {
        state.replaying = true;
        sendJson(ws, { type: 'auth', success: true });
        try {
          const missed = await eventBus.getEventsSince(pool, parsed.data.sinceSeq);
          for (const frame of missed) {
            trackAndSend(state, frame);
          }
          state.buffer.sort((a, b) => a.seq - b.seq);
          for (const frame of state.buffer) {
            trackAndSend(state, frame);
          }
          state.buffer = [];
          state.replaying = false;
        } catch {
          ws.close(1011, 'Replay failed');
        }
      } else {
        sendJson(ws, { type: 'auth', success: true });
      }
    });

    ws.on('close', () => {
      clearTimeout(authTimeout);
      clients.delete(state);
    });

    ws.on('error', () => {
      clearTimeout(authTimeout);
      clients.delete(state);
    });
  });

  const onUpgrade = (request: IncomingMessage, socket: Duplex, head: Buffer) => {
    const urlPath = (request.url ?? '').split('?')[0];
    if (urlPath !== '/ws') {
      socket.destroy();
      return;
    }
    wss.handleUpgrade(request, socket, head, (ws) => {
      wss.emit('connection', ws, request);
    });
  };

  app.server.on('upgrade', onUpgrade);

  app.addHook('onClose', async () => {
    clearInterval(eventPollTimer);
    clearInterval(sessionCheckTimer);
    unsubscribeRevoked();
    unsubscribeBus();
    app.server.off('upgrade', onUpgrade);
    for (const state of clients) {
      state.ws.close(1001, 'Server shutting down');
    }
    clients.clear();
    await new Promise<void>((resolve) => wss.close(() => resolve()));
  });
}
