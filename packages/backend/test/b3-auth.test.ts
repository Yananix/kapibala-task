import pg from 'pg';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { buildApp } from '../src/app.js';
import { ACCESS_TOKEN_TTL_SECONDS, verifyAccessToken } from '../src/auth/crypto.js';
import { loadConfig } from '../src/config.js';
import { runMigrations } from '../src/db/migrator.js';
import { createPool } from '../src/db/pool.js';

const baseUrl =
  process.env.TEST_DATABASE_URL ??
  process.env.DATABASE_URL ??
  'postgres://postgres:postgres@localhost:5432/kapibala';

function deriveDbUrl(urlStr: string, dbName: string): string {
  const url = new URL(urlStr);
  url.pathname = `/${dbName}`;
  return url.toString();
}

const maintenanceUrl = deriveDbUrl(baseUrl, 'postgres');
const testDbUrl = deriveDbUrl(baseUrl, 'kapibala_test');

function extractRefreshCookie(setCookieHeader: string | string[] | undefined): {
  rawHeader: string;
  cookiePair: string;
} {
  const list = Array.isArray(setCookieHeader)
    ? setCookieHeader
    : setCookieHeader
      ? [setCookieHeader]
      : [];
  const rawHeader = list.find((item) => item.startsWith('refresh_token=')) ?? '';
  const cookiePair = rawHeader.split(';')[0] ?? '';
  return { rawHeader, cookiePair };
}

describe('A0 Auth, RBAC & B3 Session Security', () => {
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
    await runMigrations(pool);
    await pool.query('TRUNCATE TABLE refresh_tokens, auth_sessions CASCADE');
  });

  afterAll(async () => {
    if (pool) {
      await pool.end();
    }
  });

  it('logs in admin/admin with 15-minute access token and HttpOnly refresh cookie only', async () => {
    const config = loadConfig({ DATABASE_URL: testDbUrl });
    const app = await buildApp({ config, pool });

    try {
      const res = await app.inject({
        method: 'POST',
        url: '/api/auth/login',
        payload: { username: 'admin', password: 'admin' },
      });

      expect(res.statusCode).toBe(200);
      const body = res.json();
      expect(typeof body.accessToken).toBe('string');
      expect(body.refreshToken).toBeUndefined();

      const payload = verifyAccessToken(body.accessToken, config.JWT_SECRET);
      expect(payload).not.toBeNull();
      expect(payload!.exp - payload!.iat).toBe(ACCESS_TOKEN_TTL_SECONDS);
      expect(payload!.role).toBe('admin');

      const { rawHeader, cookiePair } = extractRefreshCookie(res.headers['set-cookie']);
      expect(cookiePair.startsWith('refresh_token=')).toBe(true);
      expect(rawHeader).toContain('HttpOnly');
      expect(rawHeader).toContain('Path=/api/auth');

      const badRes = await app.inject({
        method: 'POST',
        url: '/api/auth/login',
        payload: { username: 'admin', password: 'wrong' },
      });
      expect(badRes.statusCode).toBe(401);
      expect(badRes.json()).toMatchObject({
        error: {
          code: 'UNAUTHORIZED',
          requestId: expect.any(String),
        },
      });
    } finally {
      await app.close();
    }
  });

  it('blocks unauthenticated requests with 401 and viewer write requests with 403', async () => {
    const config = loadConfig({ DATABASE_URL: testDbUrl });
    const app = await buildApp({ config, pool });

    app.post(
      '/api/_test/admin-write',
      { preHandler: [app.requireAuth, app.requireAdmin] },
      async () => ({ ok: true }),
    );

    try {
      const noAuth = await app.inject({ method: 'GET', url: '/api/accounts' });
      expect(noAuth.statusCode).toBe(401);
      expect(noAuth.json().error.code).toBe('UNAUTHORIZED');

      const viewerLogin = await app.inject({
        method: 'POST',
        url: '/api/auth/login',
        payload: { username: 'viewer', password: 'viewer' },
      });
      expect(viewerLogin.statusCode).toBe(200);
      const viewerToken = viewerLogin.json().accessToken as string;

      const accountsRes = await app.inject({
        method: 'GET',
        url: '/api/accounts',
        headers: { authorization: `Bearer ${viewerToken}` },
      });
      expect(accountsRes.statusCode).toBe(200);
      expect(accountsRes.json()).toHaveLength(6);

      const viewerWrite = await app.inject({
        method: 'POST',
        url: '/api/_test/admin-write',
        headers: { authorization: `Bearer ${viewerToken}` },
      });
      expect(viewerWrite.statusCode).toBe(403);
      expect(viewerWrite.json()).toMatchObject({
        error: {
          code: 'FORBIDDEN',
          requestId: expect.any(String),
        },
      });

      const adminLogin = await app.inject({
        method: 'POST',
        url: '/api/auth/login',
        payload: { username: 'admin', password: 'admin' },
      });
      const adminToken = adminLogin.json().accessToken as string;

      const adminWrite = await app.inject({
        method: 'POST',
        url: '/api/_test/admin-write',
        headers: { authorization: `Bearer ${adminToken}` },
      });
      expect(adminWrite.statusCode).toBe(200);
    } finally {
      await app.close();
    }
  });

  it('rotates refresh tokens and revokes entire session (new refresh + new access) on old token reuse', async () => {
    const config = loadConfig({ DATABASE_URL: testDbUrl });
    const app = await buildApp({ config, pool });

    try {
      const loginRes = await app.inject({
        method: 'POST',
        url: '/api/auth/login',
        payload: { username: 'admin', password: 'admin' },
      });
      expect(loginRes.statusCode).toBe(200);
      const { cookiePair: rt1 } = extractRefreshCookie(loginRes.headers['set-cookie']);

      // First legitimate refresh: RT1 -> RT2, AT2
      const refresh1 = await app.inject({
        method: 'POST',
        url: '/api/auth/refresh',
        headers: { cookie: rt1 },
      });
      expect(refresh1.statusCode).toBe(200);
      const at2 = refresh1.json().accessToken as string;
      const { cookiePair: rt2, rawHeader: rt2Header } = extractRefreshCookie(
        refresh1.headers['set-cookie'],
      );
      expect(rt2).not.toBe(rt1);
      expect(rt2Header).toContain('HttpOnly');

      // AT2 is valid before replay
      const meOk = await app.inject({
        method: 'GET',
        url: '/api/auth/me',
        headers: { authorization: `Bearer ${at2}` },
      });
      expect(meOk.statusCode).toBe(200);

      // Replay old RT1 -> 401 and entire session revoked
      const replay = await app.inject({
        method: 'POST',
        url: '/api/auth/refresh',
        headers: { cookie: rt1 },
      });
      expect(replay.statusCode).toBe(401);
      expect(replay.json().error.code).toBe('UNAUTHORIZED');

      // Both the newly issued RT2 AND newly issued AT2 are now immediately invalid
      const rt2AfterReplay = await app.inject({
        method: 'POST',
        url: '/api/auth/refresh',
        headers: { cookie: rt2 },
      });
      expect(rt2AfterReplay.statusCode).toBe(401);

      const at2AfterReplay = await app.inject({
        method: 'GET',
        url: '/api/auth/me',
        headers: { authorization: `Bearer ${at2}` },
      });
      expect(at2AfterReplay.statusCode).toBe(401);
    } finally {
      await app.close();
    }
  });

  it('immediately invalidates access token on logout and preserves revocation across restart', async () => {
    const config = loadConfig({ DATABASE_URL: testDbUrl });
    const app1 = await buildApp({ config, pool });

    let activeToken: string;
    let activeCookie: string;
    let loggedOutToken: string;
    let loggedOutCookie: string;

    try {
      const activeLogin = await app1.inject({
        method: 'POST',
        url: '/api/auth/login',
        payload: { username: 'admin', password: 'admin' },
      });
      activeToken = activeLogin.json().accessToken as string;
      activeCookie = extractRefreshCookie(activeLogin.headers['set-cookie']).cookiePair;

      const viewerLogin = await app1.inject({
        method: 'POST',
        url: '/api/auth/login',
        payload: { username: 'viewer', password: 'viewer' },
      });
      loggedOutToken = viewerLogin.json().accessToken as string;
      loggedOutCookie = extractRefreshCookie(viewerLogin.headers['set-cookie']).cookiePair;

      const logoutRes = await app1.inject({
        method: 'POST',
        url: '/api/auth/logout',
        headers: { authorization: `Bearer ${loggedOutToken}` },
      });
      expect(logoutRes.statusCode).toBe(200);

      // Immediately invalid on same instance
      const afterLogout = await app1.inject({
        method: 'GET',
        url: '/api/auth/me',
        headers: { authorization: `Bearer ${loggedOutToken}` },
      });
      expect(afterLogout.statusCode).toBe(401);
    } finally {
      await app1.close();
    }

    // Simulate server restart by building a fresh app instance against the same DB
    const app2 = await buildApp({ config, pool });
    try {
      const stillRevoked = await app2.inject({
        method: 'GET',
        url: '/api/auth/me',
        headers: { authorization: `Bearer ${loggedOutToken}` },
      });
      expect(stillRevoked.statusCode).toBe(401);

      const revokedRefresh = await app2.inject({
        method: 'POST',
        url: '/api/auth/refresh',
        headers: { cookie: loggedOutCookie },
      });
      expect(revokedRefresh.statusCode).toBe(401);

      const stillActive = await app2.inject({
        method: 'GET',
        url: '/api/auth/me',
        headers: { authorization: `Bearer ${activeToken}` },
      });
      expect(stillActive.statusCode).toBe(200);

      const activeRefresh = await app2.inject({
        method: 'POST',
        url: '/api/auth/refresh',
        headers: { cookie: activeCookie },
      });
      expect(activeRefresh.statusCode).toBe(200);
    } finally {
      await app2.close();
    }
  });
});
