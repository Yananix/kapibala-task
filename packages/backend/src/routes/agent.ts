import type { FastifyInstance, preHandlerHookHandler } from 'fastify';
import type { AgentService } from '../agent/agent-service.js';

export function registerAgentRoutes(options: {
  app: FastifyInstance;
  agentService: AgentService;
  requireAuth: preHandlerHookHandler;
}): void {
  const { app, agentService, requireAuth } = options;

  app.get('/api/agent-runs/:id', { preHandler: [requireAuth] }, async (request) => {
    const { id } = request.params as { id: string };
    return agentService.getRun(id);
  });

  app.get('/api/groups/:id/agent-runs', { preHandler: [requireAuth] }, async (request) => {
    const { id } = request.params as { id: string };
    return agentService.listGroupRuns(id);
  });
}
