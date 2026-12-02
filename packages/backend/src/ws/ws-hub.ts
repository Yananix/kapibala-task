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

const GAP_RETENTION_MS = 10 * 60 * 1000; // Retain uncommitted seq gaps for 10 minutes
const MAX_TRACKED_GAPS = 10_000;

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
  let maxSeenSeq: number | null = null;
  const missingSeqs = new Map<number, number>(); // seq -> firstDetectedAtMs
  let pollingEvents = false;

  // PG LISTEN/NOTIFY state for instant commit-time delivery of late/cross-instance transactions
  let listenClient: pg.PoolClient | null = null;
  let startingListener: Promise<void> | null = null;
  let listenReconnectTimer: NodeJS.Timeout | null = null;
  const notifiedSeqBatch = new Set<number>();
  let notifyFlushTimer: NodeJS.Timeout | null = null;
  let activeNotifyFlush: Promise<void> | null = null;

  function hasAuthenticatedClients(): boolean {
    for (const c of clients) {
      if (c.authenticated) return true;
    }
    return false;
  }

  async function initSeqWatermarks(hintSinceSeq?: number): Promise<void> {
    if (maxSeenSeq !== null) return;
    const res = await pool.query<{ max_seq: string }>(
      'SELECT COALESCE(MAX(seq), 0) AS max_seq FROM system_events',
    );
    const currentMax = Number(res.rows[0]?.max_seq ?? 0);
    const scanFloor =
      hintSinceSeq !== undefined
        ? Math.max(1, Math.min(hintSinceSeq + 1, currentMax - 2000))
        : Math.max(1, currentMax - 2000);

    if (currentMax >= scanFloor) {
      const gapsRes = await pool.query<{ seq: string }>(
        `SELECT g AS seq
         FROM generate_series($1::bigint, $2::bigint) AS g
         LEFT JOIN system_events e ON e.seq = g
         WHERE e.seq IS NULL`,
        [scanFloor, currentMax],
      );
      const now = Date.now();
      for (const row of gapsRes.rows) {
        missingSeqs.set(Number(row.seq), now);
      }
    }
    maxSeenSeq = currentMax;
  }

  function recordObservedSeq(seq: number): void {
    if (seq <= 0) return;
    missingSeqs.delete(seq);
    if (maxSeenSeq === null) {
      maxSeenSeq = seq;
      return;
    }
    if (seq > maxSeenSeq) {
      const now = Date.now();
      for (let gap = maxSeenSeq + 1; gap < seq; gap += 1) {
        if (missingSeqs.size < MAX_TRACKED_GAPS) {
          missingSeqs.set(gap, now);
        }
      }
      maxSeenSeq = seq;
    }
  }

  function pruneStaleGaps(): void {
    if (missingSeqs.size === 0) return;
    const cutoff = Date.now() - GAP_RETENTION_MS;
    for (const [seq, detectedAt] of missingSeqs) {
      if (detectedAt < cutoff) {
        missingSeqs.delete(seq);
      }
    }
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
    if (state.sentSeqs.size > 8192) {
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

  function broadcastFrame(frame: WsEventFrame): void {
    for (const state of clients) {
      deliverToClient(state, frame);
    }
  }

  const unsubscribeBus = eventBus.subscribe((frame) => {
    broadcastFrame(frame);
  });

  async function flushNotifiedSeqs(): Promise<void> {
    if (closing || notifiedSeqBatch.size === 0) return;
    const seqs = Array.from(notifiedSeqBatch);
    notifiedSeqBatch.clear();
    if (!hasAuthenticatedClients()) {
      for (const s of seqs) missingSeqs.delete(s);
      return;
    }
    try {
      const res = await pool.query<{
        seq: string;
        type: WsEventType;
        payload: Record<string, unknown>;
      }>(
        `SELECT seq, type, payload
         FROM system_events
         WHERE seq = ANY($1::bigint[])
         ORDER BY seq ASC`,
        [seqs],
      );
      for (const row of res.rows) {
        const seq = Number(row.seq);
        recordObservedSeq(seq);
        broadcastFrame({ seq, type: row.type, payload: row.payload });
      }
    } catch {
      // Poller with missingSeqs will catch up on transient error
    }
  }

  function scheduleNotifyFlush(): void {
    if (closing || notifyFlushTimer) return;
    notifyFlushTimer = setTimeout(() => {
      notifyFlushTimer = null;
      const p = flushNotifiedSeqs().finally(() => {
        if (activeNotifyFlush === p) activeNotifyFlush = null;
        if (notifiedSeqBatch.size > 0 && !closing) {
          scheduleNotifyFlush();
        }
      });
      activeNotifyFlush = p;
    }, 5);
  }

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
          if (msg.channel !== 'kapibala_system_events' || !msg.payload) return;
          const seq = Number(msg.payload);
          if (Number.isInteger(seq) && seq > 0) {
            notifiedSeqBatch.add(seq);
            scheduleNotifyFlush();
          }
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

  // F9: Exact gap-tracking poller from persistent `system_events` (catches cross-instance writes
  // and arbitrarily delayed commits even if LISTEN blips, with zero heuristic window drops)
  const eventPollTimer = setInterval(async () => {
    if (closing || pollingEvents || !hasAuthenticatedClients()) return;

    pollingEvents = true;
    try {
      await initSeqWatermarks();
      pruneStaleGaps();

      const highWater = maxSeenSeq ?? 0;
      const trackedGaps = Array.from(missingSeqs.keys());

      const res =
        trackedGaps.length > 0
          ? await pool.query<{
              seq: string;
              type: WsEventType;
              payload: Record<string, unknown>;
            }>(
              `SELECT seq, type, payload
               FROM system_events
               WHERE seq > $1 OR seq = ANY($2::bigint[])
               ORDER BY seq ASC
               LIMIT 1000`,
              [highWater, trackedGaps],
            )
          : await pool.query<{
              seq: string;
              type: WsEventType;
              payload: Record<string, unknown>;
            }>(
              `SELECT seq, type, payload
               FROM system_events
               WHERE seq > $1
               ORDER BY seq ASC
               LIMIT 1000`,
              [highWater],
            );

      for (const row of res.rows) {
        const seq = Number(row.seq);
        recordObservedSeq(seq);
        broadcastFrame({ seq, type: row.type, payload: row.payload });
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
    void ensurePgListener();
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

      try {
        await ensurePgListener();
        await initSeqWatermarks(parsed.data.sinceSeq);
      } catch {
        // Non-fatal; poller will retry initialization
      }

      if (parsed.data.sinceSeq !== undefined) {
        state.replaying = true;
        sendJson(ws, { type: 'auth', success: true });
        try {
          const missed = await eventBus.getEventsSince(pool, parsed.data.sinceSeq);
          for (const frame of missed) {
            recordObservedSeq(frame.seq);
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
    if (notifyFlushTimer) {
      clearTimeout(notifyFlushTimer);
      notifyFlushTimer = null;
    }
    if (startingListener) {
      await startingListener.catch(() => {});
    }
    if (activeNotifyFlush) {
      await activeNotifyFlush.catch(() => {});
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
