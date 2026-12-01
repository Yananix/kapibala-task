import type { WsEventFrame, WsEventType } from '@kapibala/shared';
import type pg from 'pg';

export type EventSubscriber = (frame: WsEventFrame) => void;

export async function recordEvent(
  db: pg.Pool | pg.PoolClient,
  type: WsEventType,
  payload: Record<string, unknown>,
): Promise<WsEventFrame> {
  const res = await db.query<{ seq: string }>(
    'INSERT INTO system_events (type, payload) VALUES ($1, $2::jsonb) RETURNING seq',
    [type, JSON.stringify(payload)],
  );
  return {
    seq: Number(res.rows[0].seq),
    type,
    payload,
  };
}

export class EventBus {
  private readonly subscribers = new Set<EventSubscriber>();

  subscribe(listener: EventSubscriber): () => void {
    this.subscribers.add(listener);
    return () => this.subscribers.delete(listener);
  }

  publish(frames: WsEventFrame | WsEventFrame[]): void {
    const list = Array.isArray(frames) ? frames : [frames];
    list.sort((a, b) => a.seq - b.seq);
    for (const frame of list) {
      for (const listener of this.subscribers) {
        try {
          listener(frame);
        } catch {
          // Isolate subscriber errors
        }
      }
    }
  }

  async recordAndPublish(
    pool: pg.Pool,
    type: WsEventType,
    payload: Record<string, unknown>,
  ): Promise<WsEventFrame> {
    const frame = await recordEvent(pool, type, payload);
    this.publish(frame);
    return frame;
  }

  async getEventsSince(pool: pg.Pool, sinceSeq: number): Promise<WsEventFrame[]> {
    const res = await pool.query<{ seq: string; type: WsEventType; payload: Record<string, unknown> }>(
      'SELECT seq, type, payload FROM system_events WHERE seq > $1 ORDER BY seq ASC',
      [sinceSeq],
    );
    return res.rows.map((row) => ({
      seq: Number(row.seq),
      type: row.type,
      payload: row.payload,
    }));
  }
}
