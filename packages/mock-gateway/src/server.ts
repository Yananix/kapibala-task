import { createMockGateway } from './index.js';

const port = Number.parseInt(process.env.PORT ?? '4001', 10);
const gateway = createMockGateway({ logger: true });

const shutdown = async () => {
  await gateway.app.close();
  process.exit(0);
};

process.on('SIGINT', () => void shutdown());
process.on('SIGTERM', () => void shutdown());

gateway.app.listen({ port, host: '0.0.0.0' }).catch((err) => {
  console.error('Mock gateway failed to start:', err);
  process.exit(1);
});
