import type { FastifyInstance, preHandlerHookHandler } from 'fastify';
import { z } from 'zod';
import type { MessageService } from '../messages/message-service.js';

const SendMessageBodySchema = z.object({
  accountId: z.string().min(1),
  text: z.string().min(1),
  clientMsgId: z.string().trim().min(1).max(128).optional(),
});

export function registerMessageRoutes(options: {
  app: FastifyInstance;
  messageService: MessageService;
  requireAuth: preHandlerHookHandler;
  requireAdmin: preHandlerHookHandler;
}): void {
  const { app, messageService, requireAuth, requireAdmin } = options;

  app.post(
    '/api/groups/:id/send',
    { preHandler: [requireAuth, requireAdmin] },
    async (request, reply) => {
      const { id } = request.params as { id: string };
      const body = SendMessageBodySchema.parse(request.body);
      const headerKey =
        typeof request.headers['idempotency-key'] === 'string'
          ? request.headers['idempotency-key'].trim() || undefined
          : undefined;
      const result = await messageService.enqueueSend({
        groupId: id,
        accountId: body.accountId,
        text: body.text,
        clientMsgId: body.clientMsgId ?? headerKey,
      });
      return reply.status(202).send(result);
    },
  );

  app.get(
    '/api/groups/:id/messages',
    { preHandler: [requireAuth] },
    async (request) => {
      const { id } = request.params as { id: string };
      const query = request.query as { before?: string; limit?: string };
      const limit = query.limit ? Number.parseInt(query.limit, 10) : 50;
      return messageService.listMessages({
        groupId: id,
        before: query.before || undefined,
        limit: Number.isFinite(limit) ? limit : 50,
      });
    },
  );
}
