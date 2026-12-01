import { randomUUID } from 'node:crypto';
import Fastify, { type FastifyInstance } from 'fastify';
import type pg from 'pg';
import type { AppConfig } from './config.js';
import { assertSchemaUpToDate } from './db/migrator.js';
import { registerErrorHandlers } from './errors.js';

export interface BuildAppOptions {
  config: AppConfig;
  pool: pg.Pool;
  logger?: boolean;
}

export async function buildApp(options: BuildAppOptions): Promise<FastifyInstance> {
  const { pool, logger = false } = options;

  // Refuse to boot if the database schema lags behind the application code.
  const schemaVersion = await assertSchemaUpToDate(pool);

  const app = Fastify({
    logger,
    genReqId: () => randomUUID(),
  });

  registerErrorHandlers(app);

  app.get('/api/health', async () => {
    await pool.query('SELECT 1');
    return {
      ok: true,
      schemaVersion,
    };
  });

  return app;
}
