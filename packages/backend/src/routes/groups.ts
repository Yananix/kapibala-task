import type { FastifyInstance, preHandlerHookHandler } from 'fastify';
import { z } from 'zod';
import type { GroupService } from '../groups/group-service.js';

const CreateGroupBodySchema = z.object({
  creatorAccountId: z.string().min(1),
  memberAccountIds: z.array(z.string().min(1)),
  idempotencyKey: z.string().trim().min(1).max(128).optional(),
});

const PatchGroupBodySchema = z.object({
  agentEnabled: z.boolean().optional(),
  autoKickEnabled: z.boolean().optional(),
});

export function registerGroupRoutes(options: {
  app: FastifyInstance;
  groupService: GroupService;
  requireAuth: preHandlerHookHandler;
  requireAdmin: preHandlerHookHandler;
}): void {
  const { app, groupService, requireAuth, requireAdmin } = options;

  app.post(
    '/api/groups',
    { preHandler: [requireAuth, requireAdmin] },
    async (request, reply) => {
      const body = CreateGroupBodySchema.parse(request.body);
      const headerKey =
        typeof request.headers['idempotency-key'] === 'string'
          ? request.headers['idempotency-key'].trim() || undefined
          : undefined;
      const result = await groupService.startCreateGroupJob({
        creatorAccountId: body.creatorAccountId,
        memberAccountIds: body.memberAccountIds,
        idempotencyKey: body.idempotencyKey ?? headerKey,
      });
      return reply.status(202).send(result);
    },
  );

  app.get('/api/groups', { preHandler: [requireAuth] }, async () => {
    return groupService.listGroups();
  });

  app.get('/api/groups/:id', { preHandler: [requireAuth] }, async (request) => {
    const { id } = request.params as { id: string };
    return groupService.getGroup(id);
  });

  app.patch(
    '/api/groups/:id',
    { preHandler: [requireAuth, requireAdmin] },
    async (request, reply) => {
      const { id } = request.params as { id: string };
      const body = PatchGroupBodySchema.parse(request.body);
      const updated = await groupService.updateGroupSettings(id, body);
      return reply.status(200).send(updated);
    },
  );

  app.post(
    '/api/groups/:id/leave-all',
    { preHandler: [requireAuth, requireAdmin] },
    async (request, reply) => {
      const { id } = request.params as { id: string };
      const result = await groupService.startLeaveAllJob(id);
      return reply.status(202).send(result);
    },
  );

  app.get('/api/jobs/:jobId', { preHandler: [requireAuth] }, async (request) => {
    const { jobId } = request.params as { jobId: string };
    return groupService.getJob(jobId);
  });
}
