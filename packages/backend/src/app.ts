import { randomUUID } from 'node:crypto';
import Fastify, { type FastifyInstance, type preHandlerHookHandler } from 'fastify';
import type pg from 'pg';
import { AccountService } from './accounts/account-service.js';
import { AgentService } from './agent/agent-service.js';
import { AuthService } from './auth/auth-service.js';
import { createRequireAuth, requireAdmin } from './auth/middleware.js';
import type { AppConfig } from './config.js';
import { assertSchemaUpToDate } from './db/migrator.js';
import { registerErrorHandlers } from './errors.js';
import { EventBus } from './events/event-bus.js';
import { GatewayClient } from './gateway/client.js';
import { GatewaySseConsumer } from './gateway/sse-consumer.js';
import { GroupService } from './groups/group-service.js';
import { MessageService } from './messages/message-service.js';
import { registerAccountRoutes } from './routes/accounts.js';
import { registerAgentRoutes } from './routes/agent.js';
import { registerAuthRoutes } from './routes/auth.js';
import { registerGroupRoutes } from './routes/groups.js';
import { registerMessageRoutes } from './routes/messages.js';
import { registerSequenceRoutes } from './routes/sequences.js';
import { SequenceService } from './sequences/sequence-service.js';
import { registerWebSocketServer } from './ws/ws-hub.js';

export interface BuildAppOptions {
  config: AppConfig;
  pool: pg.Pool;
  logger?: boolean;
  accessTokenTtlSeconds?: number;
  startBackgroundWorkers?: boolean;
  timeoutConfirmMs?: number;
  joinTimeoutMs?: number;
  agentTurnTimeoutMs?: number;
  agentWallClockLimitMs?: number;
  agentSendWaitMs?: number;
}

declare module 'fastify' {
  interface FastifyInstance {
    authService: AuthService;
    accountService: AccountService;
    groupService: GroupService;
    messageService: MessageService;
    agentService: AgentService;
    sequenceService: SequenceService;
    sseConsumer: GatewaySseConsumer;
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
    timeoutConfirmMs,
    joinTimeoutMs,
    agentTurnTimeoutMs,
    agentWallClockLimitMs,
    agentSendWaitMs,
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
  const messageService = new MessageService({
    pool,
    gateway: gatewayClient,
    accountService,
    eventBus,
    timeoutConfirmMs,
  });
  const sseConsumer = new GatewaySseConsumer({
    pool,
    gatewayUrl: config.GATEWAY_URL,
    accountService,
    messageService,
    eventBus,
  });
  const groupService = new GroupService({
    pool,
    gateway: gatewayClient,
    sseConsumer,
    joinTimeoutMs,
  });
  const agentService = new AgentService({
    pool,
    agentUrl: config.AGENT_URL,
    gateway: gatewayClient,
    messageService,
    eventBus,
    turnTimeoutMs: agentTurnTimeoutMs ?? config.AGENT_TURN_TIMEOUT_MS,
    wallClockLimitMs: agentWallClockLimitMs,
    sendWaitMs: agentSendWaitMs,
  });
  const sequenceService = new SequenceService({
    pool,
    messageService,
    eventBus,
  });

  groupService.setActiveAgentRunLookup((groupId) => agentService.getActiveRunIdForGroup(groupId));
  sseConsumer.onExternalMessage((msg) => agentService.handleExternalMessage(msg));
  messageService.onMessageSent(() => {
    void sequenceService.tick().catch(() => {});
  });

  const requireAuth = createRequireAuth(authService);

  app.decorate('authService', authService);
  app.decorate('accountService', accountService);
  app.decorate('groupService', groupService);
  app.decorate('messageService', messageService);
  app.decorate('agentService', agentService);
  app.decorate('sequenceService', sequenceService);
  app.decorate('sseConsumer', sseConsumer);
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
  registerGroupRoutes({
    app,
    groupService,
    requireAuth,
    requireAdmin,
  });
  registerMessageRoutes({
    app,
    messageService,
    requireAuth,
    requireAdmin,
  });
  registerAgentRoutes({
    app,
    agentService,
    requireAuth,
  });
  registerSequenceRoutes({
    app,
    sequenceService,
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
    messageService.startWorkers(120);
    sseConsumer.start();
    sequenceService.startScheduler(120);
    void groupService.resumeRunningJobs().catch(() => {});
    agentService.startLeasePoller(1500);
    void agentService.resumeRunningRuns().catch(() => {});
  }

  app.addHook('onClose', async () => {
    sequenceService.stopScheduler();
    accountService.stopRecoveryLoop();
    messageService.stopWorkers();
    await agentService.stop();
    await groupService.waitForIdleJobs();
    await sseConsumer.stop();
  });

  return app;
}
