import { randomUUID } from 'node:crypto';
import Fastify, { type FastifyInstance, type preHandlerHookHandler } from 'fastify';
import type pg from 'pg';
import { AccountService } from './accounts/account-service.js';
import { AuthService } from './auth/auth-service.js';
import { createRequireAuth, requireAdmin } from './auth/middleware.js';
import type { AppConfig } from './config.js';
import { assertSchemaUpToDate } from './db/migrator.js';
import { registerErrorHandlers } from './errors.js';
import { EventBus } from './events/event-bus.js';
import { GatewayClient } from './gateway/client.js';
import { registerAccountRoutes } from './routes/accounts.js';
import { registerAuthRoutes } from './routes/auth.js';
import { registerWebSocketServer } from './ws/ws-hub.js';

export interface BuildAppOptions {
  config: AppConfig;
  pool: pg.Pool;
  logger?: boolean;
  accessTokenTtlSeconds?: number;
  startBackgroundWorkers?: boolean;
}

declare module 'fastify' {
  interface FastifyInstance {
    authService: AuthService;
    accountService: AccountService;
    eventBus: EventBus;
    gatewayClient: GatewayClient;
    requireAuth: preHandlerHookHandler;
    requireAdmin: preHandlerHookHandler;
  }
}

export async function buildApp(options: BuildAppOptions): Promise<FastifyInstance> {
  const {
    config,
    pool,
    logger = false,
    accessTokenTtlSeconds,
    startBackgroundWorkers = true,
  } = options;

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
  const eventBus = new EventBus();
  const gatewayClient = new GatewayClient(config.GATEWAY_URL);
  const accountService = new AccountService({
    pool,
    gateway: gatewayClient,
    eventBus,
  });
  const requireAuth = createRequireAuth(authService);

  app.decorate('authService', authService);
  app.decorate('accountService', accountService);
  app.decorate('eventBus', eventBus);
  app.decorate('gatewayClient', gatewayClient);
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
  registerAccountRoutes({
    app,
    accountService,
    requireAuth,
    requireAdmin,
  });
  registerWebSocketServer({
    app,
    pool,
    authService,
    eventBus,
  });

  if (startBackgroundWorkers) {
    accountService.startRecoveryLoop(150);
  }

  app.addHook('onClose', async () => {
    accountService.stopRecoveryLoop();
  });

  return app;
}
