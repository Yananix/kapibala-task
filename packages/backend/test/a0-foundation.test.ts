import { ALLOWED_ACCOUNT_TRANSITIONS, isAllowedAccountTransition, isTerminalAccountStatus, type AccountStatus } from '@kapibala/shared';
import pg from 'pg';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { buildApp } from '../src/app.js';
import { loadConfig } from '../src/config.js';
import { assertSchemaUpToDate, getExpectedSchemaVersion, runMigrations } from '../src/db/migrator.js';
import { createPool } from '../src/db/pool.js';
import { SchemaOutdatedError } from '../src/errors.js';

const baseUrl = process.env.TEST_DATABASE_URL ?? process.env.DATABASE_URL ?? 'postgres://postgres:postgres@localhost:5432/kapibala';

function deriveDbUrl(urlStr: string, dbName: string): string {
  const url = new URL(urlStr);
  url.pathname = `/${dbName}`;
  return url.toString();
}

const maintenanceUrl = deriveDbUrl(baseUrl, 'postgres');
const testDbUrl = deriveDbUrl(baseUrl, 'kapibala_test');

describe('A0 Foundation', () => {
  let pool: pg.Pool;

  beforeAll(async () => {
    const adminPool = new pg.Pool({ connectionString: maintenanceUrl });
    try {
      const existing = await adminPool.query<{ exists: boolean }>(
        'SELECT EXISTS(SELECT 1 FROM pg_database WHERE datname = $1) AS exists',
        ['kapibala_test'],
      );
      if (!existing.rows[0]?.exists) {
        await adminPool.query('CREATE DATABASE kapibala_test');
      }
    } finally {
      await adminPool.end();
    }

    pool = createPool(testDbUrl);
    await pool.query(
      'DROP TABLE IF EXISTS group_member_event_watermarks, agent_tool_executions, agent_idempotency_keys, agent_pending_messages, agent_run_steps, agent_runs, jobs, gateway_event_dlq, processed_gateway_events, gateway_sync_state, sequence_run_steps, sequence_runs, sequences, messages, group_members, groups, refresh_tokens, auth_sessions, schema_migrations, system_events, accounts, users CASCADE',
    );
  });

  afterAll(async () => {
    if (pool) {
      await pool.end();
    }
  });

  it('rejects startup before migrations are applied', async () => {
    const config = loadConfig({ DATABASE_URL: testDbUrl });
    await expect(assertSchemaUpToDate(pool)).rejects.toThrow(SchemaOutdatedError);
    await expect(buildApp({ config, pool })).rejects.toThrow(SchemaOutdatedError);
  });

  it('applies migrations idempotently', async () => {
    const expected = getExpectedSchemaVersion();
    expect(expected).toBeGreaterThanOrEqual(3);
    const allVersions = Array.from({ length: expected }, (_, i) => i + 1);

    const first = await runMigrations(pool);
    expect(first.applied).toEqual(allVersions);
    expect(first.currentVersion).toBe(expected);

    const second = await runMigrations(pool);
    expect(second.applied).toEqual([]);
    expect(second.currentVersion).toBe(expected);
  });

  it('refuses to start when database schema lags behind code', async () => {
    const config = loadConfig({ DATABASE_URL: testDbUrl });
    const latest = getExpectedSchemaVersion();
    await pool.query('DELETE FROM schema_migrations WHERE version = $1', [latest]);

    await expect(buildApp({ config, pool })).rejects.toThrow(SchemaOutdatedError);

    // Restore migration state
    const restored = await runMigrations(pool);
    expect(restored.applied).toEqual([latest]);
  });

  it('serves GET /api/health and uniform 404 error format once schema is current', async () => {
    const config = loadConfig({ DATABASE_URL: testDbUrl });
    const app = await buildApp({ config, pool });

    try {
      const healthRes = await app.inject({ method: 'GET', url: '/api/health' });
      expect(healthRes.statusCode).toBe(200);
      expect(healthRes.json()).toEqual({
        ok: true,
        schemaVersion: getExpectedSchemaVersion(),
      });

      const notFoundRes = await app.inject({ method: 'GET', url: '/api/does-not-exist' });
      expect(notFoundRes.statusCode).toBe(404);
      const body = notFoundRes.json();
      expect(body).toMatchObject({
        error: {
          code: 'NOT_FOUND',
          message: expect.any(String),
          requestId: expect.any(String),
        },
      });
    } finally {
      await app.close();
    }
  });

  it('pre-seeds service accounts in idle state with null platform_user_id', async () => {
    const res = await pool.query<{ id: string; status: string; platform_user_id: string | null }>(
      'SELECT id, status, platform_user_id FROM accounts ORDER BY id ASC',
    );
    expect(res.rows.length).toBe(6);
    expect(res.rows.map((r) => r.id)).toEqual(['acc-1', 'acc-2', 'acc-3', 'acc-4', 'acc-5', 'acc-6']);
    for (const row of res.rows) {
      expect(row.status).toBe('idle');
      expect(row.platform_user_id).toBeNull();
    }
  });

  it('enforces the exact A1 account state transition matrix', () => {
    const allStatuses: AccountStatus[] = [
      'idle',
      'online',
      'rate_limited',
      'disconnected',
      'suspended',
      'session_expired',
    ];

    for (const from of allStatuses) {
      // Self-transitions are always illegal
      expect(isAllowedAccountTransition(from, from)).toBe(false);
      for (const to of allStatuses) {
        expect(isAllowedAccountTransition(from, to)).toBe(
          ALLOWED_ACCOUNT_TRANSITIONS[from].includes(to),
        );
      }
    }

    expect(isTerminalAccountStatus('suspended')).toBe(true);
    expect(isTerminalAccountStatus('session_expired')).toBe(true);
    expect(isTerminalAccountStatus('online')).toBe(false);
    expect(ALLOWED_ACCOUNT_TRANSITIONS.suspended).toEqual([]);
    expect(ALLOWED_ACCOUNT_TRANSITIONS.session_expired).toEqual([]);
  });
});
