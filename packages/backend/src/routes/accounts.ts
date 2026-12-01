import type { FastifyInstance, preHandlerHookHandler } from 'fastify';
import { z } from 'zod';
import type { AccountService } from '../accounts/account-service.js';

const AccountStatusSchema = z.enum([
  'idle',
  'online',
  'rate_limited',
  'disconnected',
  'suspended',
  'session_expired',
]);

const TransitionBodySchema = z.object({
  to: AccountStatusSchema,
  expectedFrom: AccountStatusSchema,
});

export function registerAccountRoutes(options: {
  app: FastifyInstance;
  accountService: AccountService;
  requireAuth: preHandlerHookHandler;
  requireAdmin: preHandlerHookHandler;
}): void {
  const { app, accountService, requireAuth, requireAdmin } = options;

  app.get('/api/accounts', { preHandler: [requireAuth] }, async () => {
    return accountService.listAccounts();
  });

  app.post(
    '/api/accounts/:id/connect',
    { preHandler: [requireAuth, requireAdmin] },
    async (request, reply) => {
      const { id } = request.params as { id: string };
      const result = await accountService.connectAccount(id);
      return reply.status(200).send(result);
    },
  );

  app.post(
    '/api/accounts/:id/transition',
    { preHandler: [requireAuth, requireAdmin] },
    async (request, reply) => {
      const { id } = request.params as { id: string };
      const body = TransitionBodySchema.parse(request.body);
      const result = await accountService.transitionAccount(id, body);
      return reply.status(200).send(result);
    },
  );
}
