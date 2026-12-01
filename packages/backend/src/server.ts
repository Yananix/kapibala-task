import { loadConfig } from './config.js';
import { createPool } from './db/pool.js';
import { buildApp } from './app.js';

async function main(): Promise<void> {
  const config = loadConfig();
  const pool = createPool(config.DATABASE_URL);

  try {
    const app = await buildApp({ config, pool, logger: true });

    const shutdown = async (signal: string) => {
      app.log.info({ signal }, 'Shutting down server');
      await app.close();
      await pool.end();
      process.exit(0);
    };

    process.on('SIGINT', () => void shutdown('SIGINT'));
    process.on('SIGTERM', () => void shutdown('SIGTERM'));

    await app.listen({ port: config.PORT, host: '0.0.0.0' });
  } catch (err) {
    console.error('Failed to start server:', err);
    await pool.end().catch(() => {});
    process.exit(1);
  }
}

void main();
