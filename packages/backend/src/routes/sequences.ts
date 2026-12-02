import type { FastifyInstance, preHandlerHookHandler } from 'fastify';
import { z } from 'zod';
import type { SequenceService } from '../sequences/sequence-service.js';

const CreateSequenceBodySchema = z.object({
  name: z.string().trim().min(1),
  steps: z
    .array(
      z.object({
        index: z.number().int().min(1),
        accountRole: z.enum(['admin', 'member']),
        text: z.string().min(1),
        delaySeconds: z.number().int().min(0),
      }),
    )
    .min(1),
  vars: z.record(z.string()).optional(),
  stepVars: z.record(z.record(z.string())).optional(),
});

const StartSequenceRunBodySchema = z.object({
  sequenceId: z.string().min(1),
  vars: z.record(z.string()).optional(),
  stepVars: z.record(z.record(z.string())).optional(),
});

export function registerSequenceRoutes(options: {
  app: FastifyInstance;
  sequenceService: SequenceService;
  requireAuth: preHandlerHookHandler;
  requireAdmin: preHandlerHookHandler;
}): void {
  const { app, sequenceService, requireAuth, requireAdmin } = options;

  app.post(
    '/api/sequences',
    { preHandler: [requireAuth, requireAdmin] },
    async (request, reply) => {
      const body = CreateSequenceBodySchema.parse(request.body);
      const created = await sequenceService.createSequence({
        name: body.name,
        steps: body.steps,
        vars: body.vars ?? {},
        stepVars: body.stepVars ?? {},
      });
      return reply.status(201).send(created);
    },
  );

  app.get('/api/sequences', { preHandler: [requireAuth] }, async () => {
    return sequenceService.listSequences();
  });

  app.post(
    '/api/groups/:id/sequence-runs',
    { preHandler: [requireAuth, requireAdmin] },
    async (request, reply) => {
      const { id } = request.params as { id: string };
      const body = StartSequenceRunBodySchema.parse(request.body);
      const result = await sequenceService.startSequenceRun({
        groupId: id,
        sequenceId: body.sequenceId,
        vars: body.vars ?? {},
        stepVars: body.stepVars ?? {},
      });
      return reply.status(201).send(result);
    },
  );

  app.get('/api/sequence-runs/:id', { preHandler: [requireAuth] }, async (request) => {
    const { id } = request.params as { id: string };
    return sequenceService.getSequenceRun(id);
  });
}
