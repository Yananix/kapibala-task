import type { IncomingMessage } from 'node:http';
import type { Duplex } from 'node:stream';
import type { WsEventFrame, WsEventType } from '@kapibala/shared';
import type { FastifyInstance } from 'fastify';
import type pg from 'pg';
import { WebSocket, WebSocketServer } from 'ws';
import { z } from 'zod';
import type { AuthService } from '../auth/auth-service.js';
import { publishPendingSystemEvents, type EventBus } from '../events/event-bus.js';

const AuthMessageSchema = z.object({
  type: z.literal('auth'),
  accessToken: z.string().min(1),
  sinceSeq: z.number().int().min(0).optional(),
});

interface ClientState {
  ws: WebSocket;
  authenticated: boolean;
  authenticating: boolean;
  replaying: boolean;
  sessionId: string | null;
  expMs: number;
  lastSentSeq: number;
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

  let closing = false;
  let lastDispatchedSeq: number | null = null;
  let flushing = false;
  let needsAnotherFlush = false;
  let flushTimer: NodeJS.Timeout | null = null;
  let activeFlushPromise: Promise<void> | null = null;

  // PG LISTEN/NOTIFY state for instant commit-time wakeup across instances and raw DB writers
  let listenClient: pg.PoolClient | null = null;
  let startingListener: Promise<void> | null = null;
  let listenReconnectTimer: NodeJS.Timeout | null = null;

  function hasAuthenticatedClients(): boolean {
    for (const c of clients) {
      if (c.authenticated) return true;
    }
    return false;
  }

  async function getMaxPublishedSeq(): Promise<number> {
    const res = await pool.query<{ max_seq: string }>(
      'SELECT COALESCE(MAX(published_seq), 0) AS max_seq FROM system_events',
    );
    return Number(res.rows[0]?.max_seq ?? 0);
  }

  function sendJson(ws: WebSocket, data: unknown): void {
    if (ws.readyState === WebSocket.OPEN) {
      ws.send(JSON.stringify(data));
    }
  }

  function trackAndSend(state: ClientState, frame: WsEventFrame): void {
    // Ephemeral DB-down alerts (seq === 0) pass through immediately without affecting seq cursor
    if (frame.seq === 0) {
      sendJson(state.ws, frame);
      return;
    }
    // F9: Strictly monotonically increasing `seq` guaranteed by commit-order `published_seq`
    if (frame.seq <= state.lastSentSeq) return;
    state.lastSentSeq = frame.seq;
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

  function broadcastFrame(frame: WsEventFrame): void {
    for (const state of clients) {
      deliverToClient(state, frame);
    }
  }

  async function runFlushCycle(): Promise<void> {
    if (closing || !hasAuthenticatedClients()) return;
    if (flushing) {
      needsAnotherFlush = true;
      return;
    }

    flushing = true;
    try {
      do {
        needsAnotherFlush = false;
        if (closing || !hasAuthenticatedClients()) break;

        await publishPendingSystemEvents(pool);
        if (lastDispatchedSeq === null) {
          lastDispatchedSeq = await getMaxPublishedSeq();
          continue;
        }

        const res = await pool.query<{
          published_seq: string;
          type: WsEventType;
          payload: Record<string, unknown>;
        }>(
          `SELECT published_seq, type, payload
           FROM system_events
           WHERE published_seq IS NOT NULL AND published_seq > $1
           ORDER BY published_seq ASC
           LIMIT 1000`,
          [lastDispatchedSeq],
        );

        for (const row of res.rows) {
          const seq = Number(row.published_seq);
          if (seq > lastDispatchedSeq) {
            lastDispatchedSeq = seq;
          }
          broadcastFrame({ seq, type: row.type, payload: row.payload });
        }

        if (res.rows.length === 1000) {
          needsAnotherFlush = true;
        }
      } while (needsAnotherFlush && !closing);
    } catch {
      // Ignore transient DB errors; next timer/notify tick will retry
    } finally {
      flushing = false;
    }
  }

  function scheduleFlush(delayMs = 0): void {
    if (closing || !hasAuthenticatedClients()) return;
    if (flushing) {
      needsAnotherFlush = true;
      return;
    }
    if (flushTimer) return;
    flushTimer = setTimeout(() => {
      flushTimer = null;
      const p = runFlushCycle().finally(() => {
        if (activeFlushPromise === p) activeFlushPromise = null;
      });
      activeFlushPromise = p;
    }, delayMs);
  }

  const unsubscribeBus = eventBus.subscribe((frame) => {
    // Ephemeral alerts (seq === 0, e.g. DB unreachable) bypass DB and deliver immediately
    if (frame.seq === 0) {
      broadcastFrame(frame);
      return;
    }
    // Persistent events: wake up the commit-order publisher immediately (0ms)
    scheduleFlush(0);
  });

  function ensurePgListener(): Promise<void> {
    if (closing || listenClient) return Promise.resolve();
    if (startingListener) return startingListener;

    startingListener = (async () => {
      try {
        const client = await pool.connect();
        if (closing) {
          client.release();
          return;
        }

        client.on('notification', (msg) => {
          if (msg.channel !== 'kapibala_system_events') return;
          scheduleFlush(5);
        });

        client.on('error', () => {
          if (listenClient === client) {
            listenClient = null;
            try {
              client.release(true);
            } catch {
              // Ignore release error
            }
            if (!closing && !listenReconnectTimer) {
              listenReconnectTimer = setTimeout(() => {
                listenReconnectTimer = null;
                void ensurePgListener();
              }, 250);
            }
          }
        });

        await client.query('LISTEN kapibala_system_events');
        listenClient = client;
      } catch {
        listenClient = null;
        if (!closing && !listenReconnectTimer) {
          listenReconnectTimer = setTimeout(() => {
            listenReconnectTimer = null;
            void ensurePgListener();
          }, 500);
        }
      } finally {
        startingListener = null;
      }
    })();

    return startingListener;
  }

  // Fallback periodic poller (150ms) in case LISTEN reconnects during a brief DB blip
  const eventPollTimer = setInterval(() => {
    scheduleFlush(0);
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
    if (closing) return;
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
         WHERE id = ANY($1::text[]) AND revoked_at IS NOT NULL`,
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
    void ensurePgListener();
    const state: ClientState = {
      ws,
      authenticated: false,
      authenticating: false,
      replaying: false,
      sessionId: null,
      expMs: 0,
      lastSentSeq: 0,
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
      if (state.authenticated || state.authenticating) {
        return;
      }
      state.authenticating = true;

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

      try {
        await ensurePgListener();
        await publishPendingSystemEvents(pool);
        if (lastDispatchedSeq === null) {
          lastDispatchedSeq = await getMaxPublishedSeq();
        }
      } catch {
        // Non-fatal; poller will retry initialization
      }

      if (parsed.data.sinceSeq !== undefined) {
        state.replaying = true;
        sendJson(ws, { type: 'auth', success: true });
        try {
          const missed = await eventBus.getEventsSince(pool, parsed.data.sinceSeq);
          for (const frame of missed) {
            if (lastDispatchedSeq === null || frame.seq > lastDispatchedSeq) {
              lastDispatchedSeq = frame.seq;
            }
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
    closing = true;
    clearInterval(eventPollTimer);
    clearInterval(sessionCheckTimer);
    if (listenReconnectTimer) {
      clearTimeout(listenReconnectTimer);
      listenReconnectTimer = null;
    }
    if (flushTimer) {
      clearTimeout(flushTimer);
      flushTimer = null;
    }
    if (startingListener) {
      await startingListener.catch(() => {});
    }
    if (activeFlushPromise) {
      await activeFlushPromise.catch(() => {});
    }
    if (listenClient) {
      const c = listenClient;
      listenClient = null;
      c.removeAllListeners('notification');
      c.removeAllListeners('error');
      await c.query('UNLISTEN kapibala_system_events').catch(() => {});
      c.release();
    }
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
