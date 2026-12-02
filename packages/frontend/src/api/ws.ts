import type { WsEventFrame } from '@kapibala/shared';
import { getAccessToken, refreshAccessToken } from './client';

export type WsStatus = 'disconnected' | 'connecting' | 'connected';
export type WsListener = (frame: WsEventFrame) => void;

export class PlatformWsClient {
  private ws: WebSocket | null = null;
  private status: WsStatus = 'disconnected';
  private lastSeq = 0;
  private contiguousSeq = 0;
  private gapDetectedAt = 0;
  private hasAuthenticatedOnce = false;
  private seenSeqs = new Set<number>();
  private listeners = new Set<WsListener>();
  private statusListeners = new Set<(status: WsStatus) => void>();
  private reconnectTimer: number | null = null;
  private active = false;
  private attempt = 0;

  start(): void {
    if (this.active) return;
    this.active = true;
    this.attempt = 0;
    this.connect();
  }

  stop(): void {
    this.active = false;
    this.lastSeq = 0;
    this.contiguousSeq = 0;
    this.gapDetectedAt = 0;
    this.hasAuthenticatedOnce = false;
    this.seenSeqs.clear();
    if (this.reconnectTimer !== null) {
      window.clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.ws) {
      this.ws.onclose = null;
      this.ws.close();
      this.ws = null;
    }
    this.setStatus('disconnected');
  }

  getStatus(): WsStatus {
    return this.status;
  }

  subscribe(listener: WsListener): () => void {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  }

  onStatusChange(listener: (status: WsStatus) => void): () => void {
    this.statusListeners.add(listener);
    listener(this.status);
    return () => this.statusListeners.delete(listener);
  }

  private setStatus(next: WsStatus): void {
    if (this.status === next) return;
    this.status = next;
    for (const cb of this.statusListeners) {
      cb(next);
    }
  }

  private connect(): void {
    if (!this.active) return;
    const token = getAccessToken();
    if (!token) {
      this.active = false;
      this.setStatus('disconnected');
      return;
    }

    this.setStatus('connecting');
    const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    const ws = new WebSocket(`${protocol}//${window.location.host}/ws`);
    this.ws = ws;

    ws.onopen = () => {
      const currentToken = getAccessToken();
      if (!currentToken) {
        ws.close();
        return;
      }
      const authMsg: { type: 'auth'; accessToken: string; sinceSeq?: number } = {
        type: 'auth',
        accessToken: currentToken,
      };
      // Send contiguousSeq on reconnect so any late-committing gap below lastSeq is also replayed!
      if (this.hasAuthenticatedOnce || this.lastSeq > 0) {
        const hasOpenGap =
          this.contiguousSeq < this.lastSeq &&
          this.gapDetectedAt > 0 &&
          Date.now() - this.gapDetectedAt < 60_000;
        authMsg.sinceSeq = hasOpenGap ? this.contiguousSeq : this.lastSeq;
      }
      ws.send(JSON.stringify(authMsg));
    };

    ws.onmessage = (ev) => {
      try {
        const msg = JSON.parse(String(ev.data)) as Record<string, unknown>;
        if (msg.type === 'auth') {
          if (msg.success === true) {
            this.attempt = 0;
            this.hasAuthenticatedOnce = true;
            this.setStatus('connected');
          } else {
            // Try refreshing token on auth failure; close either way so stale socket does not linger
            void refreshAccessToken().then((refreshed) => {
              if (!refreshed) {
                this.active = false;
              }
              ws.close();
            });
          }
          return;
        }

        if (typeof msg.seq === 'number' && typeof msg.type === 'string') {
          // F9: Ephemeral alerts (seq === 0) pass straight to listeners without altering seq cursor
          if (msg.seq === 0) {
            const frame = msg as unknown as WsEventFrame;
            for (const listener of this.listeners) {
              listener(frame);
            }
            return;
          }
          if (this.seenSeqs.has(msg.seq)) {
            return;
          }
          if (this.lastSeq === 0 && this.contiguousSeq === 0) {
            this.contiguousSeq = msg.seq - 1;
          }
          this.seenSeqs.add(msg.seq);
          if (msg.seq > this.lastSeq) {
            this.lastSeq = msg.seq;
          }
          while (this.seenSeqs.has(this.contiguousSeq + 1)) {
            this.contiguousSeq += 1;
          }
          this.gapDetectedAt =
            this.contiguousSeq < this.lastSeq ? this.gapDetectedAt || Date.now() : 0;

          if (this.seenSeqs.size > 5000) {
            // Keep memory bounded while retaining recent seqs and everything above contiguousSeq
            const cutoff = Math.min(this.contiguousSeq, this.lastSeq - 2000);
            for (const s of this.seenSeqs) {
              if (s < cutoff) this.seenSeqs.delete(s);
            }
          }
          const frame = msg as unknown as WsEventFrame;
          for (const listener of this.listeners) {
            listener(frame);
          }
        }
      } catch {
        // Ignore malformed frame
      }
    };

    ws.onerror = () => {
      // onclose will trigger reconnect
    };

    ws.onclose = () => {
      if (this.ws === ws) {
        this.ws = null;
      }
      this.setStatus('disconnected');
      if (this.active) {
        this.attempt += 1;
        // Fast reconnect (<= 1s) so missed events appear within 3 seconds per B4
        const delayMs = Math.min(1000, 300 * this.attempt);
        this.reconnectTimer = window.setTimeout(() => {
          this.reconnectTimer = null;
          this.connect();
        }, delayMs);
      }
    };
  }
}

export const wsClient = new PlatformWsClient();
