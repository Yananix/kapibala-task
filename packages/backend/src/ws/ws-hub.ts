import type { IncomingMessage } from 'node:http';
import type { Duplex } from 'node:stream';
import type { WsEventFrame } from '@kapibala/shared';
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

  function sendJson(ws: WebSocket, data: unknown): void {
    if (ws.readyState === WebSocket.OPEN) {
      ws.send(JSON.stringify(data));
    }
  }

  function deliverToClient(state: ClientState, frame: WsEventFrame): void {
    if (!state.authenticated) return;
    if (state.replaying) {
      state.buffer.push(frame);
      return;
    }
    if (frame.seq <= state.lastSentSeq) return;
    state.lastSentSeq = frame.seq;
    sendJson(state.ws, frame);
  }

  const unsubscribeBus = eventBus.subscribe((frame) => {
    for (const state of clients) {
      deliverToClient(state, frame);
    }
  });

  wss.on('connection', (ws) => {
    const state: ClientState = {
      ws,
      authenticated: false,
      replaying: false,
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

      try {
        await authService.verifyAccessTokenActive(parsed.data.accessToken);
      } catch {
        clearTimeout(authTimeout);
        sendJson(ws, { type: 'auth', success: false });
        ws.close(4001, 'Unauthorized');
        return;
      }

      clearTimeout(authTimeout);
      state.authenticated = true;

      if (parsed.data.sinceSeq !== undefined) {
        state.replaying = true;
        sendJson(ws, { type: 'auth', success: true });
        try {
          const missed = await eventBus.getEventsSince(pool, parsed.data.sinceSeq);
          for (const frame of missed) {
            if (frame.seq > state.lastSentSeq) {
              state.lastSentSeq = frame.seq;
              sendJson(ws, frame);
            }
          }
          state.buffer.sort((a, b) => a.seq - b.seq);
          for (const frame of state.buffer) {
            if (frame.seq > state.lastSentSeq) {
              state.lastSentSeq = frame.seq;
              sendJson(ws, frame);
            }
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
    unsubscribeBus();
    app.server.off('upgrade', onUpgrade);
    for (const state of clients) {
      state.ws.close(1001, 'Server shutting down');
    }
    clients.clear();
    await new Promise<void>((resolve) => wss.close(() => resolve()));
  });
}
