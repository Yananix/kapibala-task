import { existsSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import dotenv from 'dotenv';
import { z } from 'zod';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const rootEnvPath = path.resolve(__dirname, '../../../.env');
const cwdEnvPath = path.resolve(process.cwd(), '.env');

if (existsSync(rootEnvPath)) {
  dotenv.config({ path: rootEnvPath });
} else if (existsSync(cwdEnvPath)) {
  dotenv.config({ path: cwdEnvPath });
}

const ConfigSchema = z.object({
  PORT: z.coerce.number().int().min(1).max(65535).default(3000),
  DATABASE_URL: z
    .string()
    .min(1)
    .default('postgres://postgres:postgres@localhost:5432/kapibala'),
  GATEWAY_URL: z.string().url().default('http://localhost:4001'),
  AGENT_URL: z.string().url().default('http://localhost:4002'),
  JWT_SECRET: z.string().min(1).default('dev-secret-change-in-production'),
  MEDIA_DIR: z.string().min(1).default('./media'),
  MEDIA_RETENTION_DAYS: z.coerce.number().int().min(1).default(30),
  AGENT_TURN_TIMEOUT_MS: z.coerce.number().int().min(1000).default(12000),
});

export type AppConfig = z.infer<typeof ConfigSchema>;

export function loadConfig(env: NodeJS.ProcessEnv = process.env): AppConfig {
  return ConfigSchema.parse(env);
}
