import type { WsEventFrame, WsEventType } from '@kapibala/shared';
import type pg from 'pg';

export type EventSubscriber = (frame: WsEventFrame) => void;

const WS_PUBLISHER_LOCK_KEY = 'kapibala:ws_publisher';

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

/**
 * F9: Atomically assigns strictly monotonically increasing `published_seq` values to all
 * committed, unpublished rows in `system_events` under a single serialized PostgreSQL
 * transaction advisory lock. Because uncommitted rows are invisible to this transaction,
 * late-committing transactions always receive a `published_seq` strictly greater than any
 * previously published event.
 */
export async function publishPendingSystemEvents(pool: pg.Pool): Promise<number> {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    await client.query('SELECT pg_advisory_xact_lock(hashtext($1))', [WS_PUBLISHER_LOCK_KEY]);
    const res = await client.query<{ published_seq: string }>(
      `WITH pending AS (
         SELECT seq
         FROM system_events
         WHERE published_seq IS NULL
         ORDER BY seq ASC
         FOR UPDATE
       )
       UPDATE system_events e
       SET published_seq = nextval('system_events_published_seq')
       FROM pending p
       WHERE e.seq = p.seq
       RETURNING e.published_seq`,
    );
    await client.query('COMMIT');
    return res.rowCount ?? 0;
  } catch (err) {
    await client.query('ROLLBACK').catch(() => {});
    throw err;
  } finally {
    client.release();
  }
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
    await publishPendingSystemEvents(pool);
    const res = await pool.query<{
      published_seq: string;
      type: WsEventType;
      payload: Record<string, unknown>;
    }>(
      `SELECT published_seq, type, payload
       FROM system_events
       WHERE published_seq IS NOT NULL AND published_seq > $1
       ORDER BY published_seq ASC`,
      [sinceSeq],
    );
    return res.rows.map((row) => ({
      seq: Number(row.published_seq),
      type: row.type,
      payload: row.payload,
    }));
  }
}
