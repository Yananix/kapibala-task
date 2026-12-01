import { createMockAgent } from './index.js';

const port = Number.parseInt(process.env.PORT ?? '4002', 10);
const agent = createMockAgent({ logger: true });

const shutdown = async () => {
  await agent.app.close();
  process.exit(0);
};

process.on('SIGINT', () => void shutdown());
process.on('SIGTERM', () => void shutdown());

agent.app.listen({ port, host: '0.0.0.0' }).catch((err) => {
  console.error('Mock agent failed to start:', err);
  process.exit(1);
});
