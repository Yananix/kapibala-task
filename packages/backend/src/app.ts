import { randomUUID } from 'node:crypto';
import type { AccountStatus } from '@kapibala/shared';
import Fastify, { type FastifyInstance, type preHandlerHookHandler } from 'fastify';
import type pg from 'pg';
import { AuthService } from './auth/auth-service.js';
import { createRequireAuth, requireAdmin } from './auth/middleware.js';
import type { AppConfig } from './config.js';
import { assertSchemaUpToDate } from './db/migrator.js';
import { registerErrorHandlers } from './errors.js';
import { registerAuthRoutes } from './routes/auth.js';

export interface BuildAppOptions {
  config: AppConfig;
  pool: pg.Pool;
  logger?: boolean;
  accessTokenTtlSeconds?: number;
}

declare module 'fastify' {
  interface FastifyInstance {
    authService: AuthService;
    requireAuth: preHandlerHookHandler;
    requireAdmin: preHandlerHookHandler;
  }
}

export async function buildApp(options: BuildAppOptions): Promise<FastifyInstance> {
  const { config, pool, logger = false, accessTokenTtlSeconds } = options;

  // Refuse to boot if the database schema lags behind the application code.
  const schemaVersion = await assertSchemaUpToDate(pool);

  const app = Fastify({
    logger,
    genReqId: () => randomUUID(),
  });

  registerErrorHandlers(app);

  const authService = new AuthService({
    pool,
    jwtSecret: config.JWT_SECRET,
    accessTokenTtlSeconds,
  });
  const requireAuth = createRequireAuth(authService);

  app.decorate('authService', authService);
  app.decorate('requireAuth', requireAuth);
  app.decorate('requireAdmin', requireAdmin);

  app.get('/api/health', async () => {
    await pool.query('SELECT 1');
    return {
      ok: true,
      schemaVersion,
    };
  });

  registerAuthRoutes(app, authService, requireAuth);

  app.get('/api/accounts', { preHandler: [requireAuth] }, async () => {
    const res = await pool.query<{
      id: string;
      status: AccountStatus;
      platform_user_id: string | null;
      rate_limited_until: Date | null;
    }>(
      'SELECT id, status, platform_user_id, rate_limited_until FROM accounts ORDER BY id ASC',
    );
    return res.rows.map((row) => ({
      id: row.id,
      status: row.status,
      platformUserId: row.platform_user_id,
      rateLimitedUntil: row.rate_limited_until ? row.rate_limited_until.toISOString() : null,
    }));
  });

  return app;
}
