import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync, readFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { expect, test, type Page } from '@playwright/test';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const frontendDir = path.resolve(__dirname, '..');
const rootDir = path.resolve(frontendDir, '../..');

const GATEWAY_PORT = 14001;
const AGENT_PORT = 14002;
const BACKEND_PORT = 13100;
const FRONTEND_PORT = 15173;

const GATEWAY_URL = `http://127.0.0.1:${GATEWAY_PORT}`;
const AGENT_URL = `http://127.0.0.1:${AGENT_PORT}`;
const BACKEND_URL = `http://127.0.0.1:${BACKEND_PORT}`;
const FRONTEND_URL = `http://127.0.0.1:${FRONTEND_PORT}`;

function readDotEnvDatabaseUrl(): string | undefined {
  const envPath = path.join(rootDir, '.env');
  if (!existsSync(envPath)) return undefined;
  const content = readFileSync(envPath, 'utf8');
  for (const rawLine of content.split('\n')) {
    const line = rawLine.trim();
    if (!line || line.startsWith('#')) continue;
    const eqIdx = line.indexOf('=');
    if (eqIdx === -1) continue;
    const key = line.slice(0, eqIdx).trim();
    const val = line.slice(eqIdx + 1).trim();
    if (key === 'DATABASE_URL') return val;
  }
  return undefined;
}

function deriveDbUrl(urlStr: string, dbName: string): string {
  const url = new URL(urlStr);
  url.pathname = `/${dbName}`;
  return url.toString();
}

async function waitForHttp(url: string, timeoutMs = 20_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  let lastErr: unknown = null;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(url);
      if (res.status < 500) return;
      lastErr = new Error(`HTTP ${res.status} from ${url}`);
    } catch (err) {
      lastErr = err;
    }
    await new Promise((r) => setTimeout(r, 200));
  }
  throw new Error(`Timed out waiting for ${url}: ${String(lastErr)}`);
}

async function runCommand(cmd: string, args: string[], env: NodeJS.ProcessEnv, cwd: string): Promise<void> {
  await new Promise<void>((resolve, reject) => {
    const child = spawn(cmd, args, { cwd, env, stdio: 'pipe' });
    let stderr = '';
    child.stderr?.on('data', (chunk) => {
      stderr += String(chunk);
    });
    child.on('error', reject);
    child.on('exit', (code) => {
      if (code === 0) resolve();
      else reject(new Error(`${cmd} ${args.join(' ')} exited with ${code}: ${stderr}`));
    });
  });
}

function spawnService(
  name: string,
  cmd: string,
  args: string[],
  env: NodeJS.ProcessEnv,
  cwd: string,
): ChildProcess {
  const child = spawn(cmd, args, { cwd, env, stdio: 'pipe' });
  child.stderr?.on('data', (chunk) => {
    const msg = String(chunk).trim();
    if (msg) {
      // eslint-disable-next-line no-console
      console.error(`[${name}] ${msg}`);
    }
  });
  return child;
}

async function killProcess(child: ChildProcess | undefined): Promise<void> {
  if (!child || child.killed || child.exitCode !== null) return;
  await new Promise<void>((resolve) => {
    const timer = setTimeout(() => {
      child.kill('SIGKILL');
      resolve();
    }, 3000);
    child.once('exit', () => {
      clearTimeout(timer);
      resolve();
    });
    child.kill('SIGTERM');
  });
}

test.describe.serial('C3 E2E: 登录 → 建群 → 打开群 → 查看 Agent Run 步骤', () => {
  const children: ChildProcess[] = [];
  let page: Page;
  let gatewayGroupId = '';

  test.beforeAll(async ({ browser }) => {
    const baseDbUrl =
      process.env.TEST_DATABASE_URL ??
      process.env.DATABASE_URL ??
      readDotEnvDatabaseUrl() ??
      'postgres://postgres:postgres@localhost:5433/kapibala';

    const maintenanceUrl = deriveDbUrl(baseDbUrl, 'postgres');
    const testDbUrl = deriveDbUrl(baseDbUrl, 'kapibala_e2e_test');

    // Ensure kapibala_e2e_test DB exists (isolated from backend unit test DB kapibala_test)
    await runCommand(
      'node',
      [
        '-e',
        `import('pg').then(async ({ default: pg }) => {
          const admin = new pg.Pool({ connectionString: process.env.MAINTENANCE_URL });
          try {
            const r = await admin.query('SELECT EXISTS(SELECT 1 FROM pg_database WHERE datname = $1) AS exists', ['kapibala_e2e_test']);
            if (!r.rows[0]?.exists) await admin.query('CREATE DATABASE kapibala_e2e_test');
          } finally {
            await admin.end();
          }
        })`,
      ],
      { ...process.env, MAINTENANCE_URL: maintenanceUrl },
      rootDir,
    );

    await runCommand(
      'npm',
      ['--workspace=@kapibala/backend', 'run', 'db:migrate'],
      { ...process.env, DATABASE_URL: testDbUrl },
      rootDir,
    );

    await runCommand(
      'node',
      [
        '-e',
        `import('pg').then(async ({ default: pg }) => {
          const pool = new pg.Pool({ connectionString: process.env.TEST_DB_URL });
          try {
            await pool.query('TRUNCATE TABLE agent_tool_executions, agent_idempotency_keys, agent_pending_messages, agent_run_steps, agent_runs, jobs, gateway_event_dlq, processed_gateway_events, sequence_run_steps, sequence_runs, sequences, messages, group_members, groups, system_events, refresh_tokens, auth_sessions CASCADE');
            await pool.query("UPDATE gateway_sync_state SET last_event_id = 0 WHERE id = 'default'");
            await pool.query("UPDATE accounts SET status = 'idle', platform_user_id = NULL, rate_limited_until = NULL, version = 0");
          } finally {
            await pool.end();
          }
        })`,
      ],
      { ...process.env, TEST_DB_URL: testDbUrl },
      rootDir,
    );

    // Start isolated E2E stack: mock-gateway, mock-agent, backend, frontend
    children.push(
      spawnService(
        'mock-gateway',
        'node',
        ['packages/mock-gateway/dist/server.js'],
        { ...process.env, PORT: String(GATEWAY_PORT), HOST: '127.0.0.1' },
        rootDir,
      ),
    );
    children.push(
      spawnService(
        'mock-agent',
        'node',
        ['packages/mock-agent/dist/server.js'],
        { ...process.env, PORT: String(AGENT_PORT), HOST: '127.0.0.1' },
        rootDir,
      ),
    );

    await Promise.all([
      waitForHttp(`${GATEWAY_URL}/health`),
      waitForHttp(`${AGENT_URL}/health`),
    ]);

    children.push(
      spawnService(
        'backend',
        'node',
        ['packages/backend/dist/server.js'],
        {
          ...process.env,
          PORT: String(BACKEND_PORT),
          HOST: '127.0.0.1',
          DATABASE_URL: testDbUrl,
          GATEWAY_URL,
          AGENT_URL,
          JWT_SECRET: 'e2e-test-secret',
        },
        rootDir,
      ),
    );
    await waitForHttp(`${BACKEND_URL}/api/health`);

    children.push(
      spawnService(
        'frontend',
        'npx',
        ['vite', '--host', '127.0.0.1', '--port', String(FRONTEND_PORT), '--strictPort'],
        {
          ...process.env,
          VITE_BACKEND_URL: BACKEND_URL,
        },
        frontendDir,
      ),
    );
    await waitForHttp(FRONTEND_URL);
    page = await browser.newPage({ baseURL: FRONTEND_URL });
  });

  test.afterAll(async () => {
    if (page) {
      await page.close();
    }
    for (const child of children.reverse()) {
      await killProcess(child);
    }
  });

  test('1. 登录控制台并确认 WebSocket 已连接', async () => {
    await page.goto('/login');
    await expect(page.getByRole('heading', { name: '多账号群组消息平台' })).toBeVisible();

    await page.locator('#username').fill('admin');
    await page.locator('#password').fill('admin');
    await page.getByRole('button', { name: '登录', exact: true }).click();

    await expect(page).toHaveURL(/\/accounts$/);
    await expect(page.getByText('WS 已连接')).toBeVisible();
  });

  test('2. 在账号列表页将 acc-1 和 acc-2 重连上线', async () => {
    for (const accId of ['acc-1', 'acc-2']) {
      const row = page.locator('tbody tr', { hasText: accId });
      await expect(row).toBeVisible();
      await row.getByRole('button', { name: '重连' }).click();
      await expect(row.getByText('online', { exact: true })).toBeVisible();
    }
  });

  test('3. 在群组管理页通过弹窗创建新群组', async () => {
    await page.getByRole('link', { name: '群组管理' }).click();
    await expect(page).toHaveURL(/\/groups$/);

    await page.getByRole('button', { name: '新建群组' }).click();
    await expect(page.getByRole('heading', { name: '新建群组' })).toBeVisible();

    await page.locator('form select').selectOption('acc-1');
    await page.locator('form label', { hasText: 'acc-2' }).locator('input[type="checkbox"]').check();
    await page.getByRole('button', { name: '创建', exact: true }).click();

    await expect(page.getByText(/建群任务 .*finished/)).toBeVisible();
    await expect(page.getByRole('link', { name: '进入群详情 →' }).first()).toBeVisible();
  });

  test('4. 打开群详情页并开启 Agent 自动应答', async () => {
    await page.getByRole('link', { name: '进入群详情 →' }).first().click();
    await expect(page).toHaveURL(/\/groups\/grp_/);
    await expect(page.getByRole('heading', { name: '消息时间线' })).toBeVisible();

    const metaText = (await page.getByText(/gatewayGroupId:/).textContent()) ?? '';
    const match = /gatewayGroupId:\s*([^\s·]+)/.exec(metaText);
    expect(match?.[1]).toBeTruthy();
    gatewayGroupId = match![1];

    const agentToggle = page.getByRole('button', { name: /Agent:/ });
    if ((await agentToggle.textContent())?.includes('已关闭')) {
      await agentToggle.click();
    }
    await expect(page.getByRole('button', { name: 'Agent: 已开启' })).toBeVisible();
  });

  test('5. 注入外部消息并在消息时间线看到 Agent 自动回复', async () => {
    const emitRes = await page.request.post(`${GATEWAY_URL}/_control/emit-external-message`, {
      data: {
        groupId: gatewayGroupId,
        senderPlatformUserId: 'ext_e2e_user',
        text: '你好，请帮我介绍一下群规则',
      },
    });
    expect(emitRes.ok()).toBeTruthy();

    await expect(page.getByText('你好，请帮我介绍一下群规则').first()).toBeVisible();
    await expect(page.getByText(/已自动回复/).first()).toBeVisible();
  });

  test('6. 打开 Agent Run 详情页并验证完整执行步骤与原始响应', async () => {
    const agentRunLink = page.locator('a[href^="/agent-runs/"]').first();
    await expect(agentRunLink).toBeVisible();
    await expect(agentRunLink).toContainText('finished');
    await agentRunLink.click();

    await expect(page).toHaveURL(/\/agent-runs\//);
    await expect(page.getByRole('heading', { name: /Agent Run:/ })).toBeVisible();
    await expect(page.getByText('finished', { exact: true }).first()).toBeVisible();

    await expect(page.getByRole('heading', { name: '执行步骤 (3)' })).toBeVisible();
    await expect(page.getByText('get_recent_messages')).toBeVisible();
    await expect(page.getByText('send_message')).toBeVisible();
    await expect(page.getByText('audit: pass')).toBeVisible();
    await expect(page.getByText('final', { exact: true }).first()).toBeVisible();

    const rawBtn = page.getByRole('button', { name: '查看原始响应体 (rawResponse)' }).first();
    await expect(rawBtn).toBeVisible();
    await rawBtn.click();
    await expect(page.getByRole('button', { name: '收起原始响应体 (rawResponse)' }).first()).toBeVisible();
  });
});
