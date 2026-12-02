import { createHash } from 'node:crypto';
import { readdirSync, readFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import type pg from 'pg';
import { SchemaOutdatedError } from '../errors.js';

const MIGRATION_LOCK_KEY = 789456123;

// Historical checksums of migrations that were briefly published with equivalent DDL
// producing the exact same final schema (e.g., 52b994c's idempotent 014 variant).
const COMPATIBLE_LEGACY_CHECKSUMS: Readonly<Record<number, ReadonlySet<string>>> = {
  14: new Set(['1dbd7194c190c131e66303612b698468f3fdb83919161cdcc3f031a3d7ce00a3']),
};

interface MigrationFile {
  version: number;
  filename: string;
  sql: string;
  checksum: string;
}

function getMigrationsDir(): string {
  return fileURLToPath(new URL('./migrations', import.meta.url));
}

function loadMigrationFiles(): MigrationFile[] {
  const dir = getMigrationsDir();
  const entries = readdirSync(dir, { withFileTypes: true })
    .filter((entry) => entry.isFile() && entry.name.endsWith('.sql'))
    .map((entry) => entry.name);

  const seenVersions = new Set<number>();
  const migrations: MigrationFile[] = [];

  for (const filename of entries) {
    const match = /^(\d+)_.*\.sql$/.exec(filename);
    if (!match) {
      throw new Error(`Invalid migration filename "${filename}": expected <number>_<name>.sql`);
    }
    const version = Number.parseInt(match[1], 10);
    if (seenVersions.has(version)) {
      throw new Error(`Duplicate migration version ${version} (${filename})`);
    }
    seenVersions.add(version);

    const sql = readFileSync(path.join(dir, filename), 'utf8');
    const checksum = createHash('sha256').update(sql).digest('hex');
    migrations.push({ version, filename, sql, checksum });
  }

  migrations.sort((a, b) => a.version - b.version);
  return migrations;
}

export function getExpectedSchemaVersion(): number {
  const migrations = loadMigrationFiles();
  return migrations.length === 0 ? 0 : migrations[migrations.length - 1].version;
}

export async function runMigrations(
  pool: pg.Pool,
): Promise<{ applied: number[]; currentVersion: number }> {
  const migrations = loadMigrationFiles();
  const client = await pool.connect();

  try {
    await client.query('SELECT pg_advisory_lock($1)', [MIGRATION_LOCK_KEY]);

    await client.query(`
      CREATE TABLE IF NOT EXISTS schema_migrations (
        version INTEGER PRIMARY KEY,
        filename TEXT NOT NULL,
        checksum TEXT NOT NULL,
        applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )
    `);

    const existing = await client.query<{ version: number; filename: string; checksum: string }>(
      'SELECT version, filename, checksum FROM schema_migrations ORDER BY version ASC',
    );
    const appliedMap = new Map(existing.rows.map((row) => [row.version, row]));

    const applied: number[] = [];
    for (const migration of migrations) {
      const prior = appliedMap.get(migration.version);
      if (prior) {
        if (prior.checksum !== migration.checksum) {
          if (COMPATIBLE_LEGACY_CHECKSUMS[migration.version]?.has(prior.checksum)) {
            await client.query('UPDATE schema_migrations SET checksum = $2 WHERE version = $1', [
              migration.version,
              migration.checksum,
            ]);
            continue;
          }
          throw new Error(
            `Checksum mismatch for already-applied migration ${migration.version} (${migration.filename})`,
          );
        }
        continue;
      }

      await client.query('BEGIN');
      try {
        await client.query(migration.sql);
        await client.query(
          'INSERT INTO schema_migrations (version, filename, checksum) VALUES ($1, $2, $3)',
          [migration.version, migration.filename, migration.checksum],
        );
        await client.query('COMMIT');
        applied.push(migration.version);
      } catch (err) {
        await client.query('ROLLBACK');
        throw err;
      }
    }

    const versionRes = await client.query<{ max_version: number }>(
      'SELECT COALESCE(MAX(version), 0) AS max_version FROM schema_migrations',
    );
    return {
      applied,
      currentVersion: Number(versionRes.rows[0]?.max_version ?? 0),
    };
  } finally {
    await client.query('SELECT pg_advisory_unlock($1)', [MIGRATION_LOCK_KEY]).catch(() => {});
    client.release();
  }
}

export async function assertSchemaUpToDate(pool: pg.Pool): Promise<number> {
  const expected = getExpectedSchemaVersion();
  const regRes = await pool.query<{ table_name: string | null }>(
    "SELECT to_regclass('public.schema_migrations') AS table_name",
  );
  if (!regRes.rows[0]?.table_name) {
    throw new SchemaOutdatedError(0, expected);
  }

  const versionRes = await pool.query<{ max_version: number }>(
    'SELECT COALESCE(MAX(version), 0) AS max_version FROM schema_migrations',
  );
  const current = Number(versionRes.rows[0]?.max_version ?? 0);
  if (current < expected) {
    throw new SchemaOutdatedError(current, expected);
  }
  return current;
}
