import { loadConfig } from '../config.js';
import { createPool } from './pool.js';
import { runMigrations } from './migrator.js';

async function main(): Promise<void> {
  const config = loadConfig();
  const pool = createPool(config.DATABASE_URL);
  try {
    const result = await runMigrations(pool);
    console.log(
      JSON.stringify({
        ok: true,
        applied: result.applied,
        currentVersion: result.currentVersion,
      }),
    );
  } finally {
    await pool.end();
  }
}

main().catch((err) => {
  console.error('Migration failed:', err);
  process.exit(1);
});
