# 多账号群组消息平台 (`kapibala-task`)

基于 **Node.js + TypeScript + PostgreSQL 17 + React 18** 实现的多账号群组消息平台后端、操作控制台与外部模拟服务（消息网关 + Tool-Use Agent）。

```
        操作控制台前端 (React 18 + TS + Vite + Tailwind)
                       │ REST + WebSocket (/api, /ws)
        核心后端服务 (Node.js + Fastify + TS + PostgreSQL)
          ├── 认证与会话安全（RBAC、Refresh Token 轮换与重放吊销）
          ├── 账号状态机（转移矩阵、CAS 并发、终态原子级联、限流自动恢复）
          ├── 网关接入与可靠消息时间线（SSE 持久化消费、504 防双发、游标分页）
          ├── 群异步生命周期（建群/邀请重试/提权、leave-all 顺序与对账）
          ├── Agent 接入引擎（单群互斥、待处理合批、审计阻断、幂等、崩溃续跑）
          └── 定时序列引擎（变量继承与预检、单群互斥、角色选号、重启防雪崩）
                 │                                      │
        Mock Gateway (HTTP + SSE)              Mock Agent (Tool-Use + Audit)
```

---

## 目录结构

```
.
├── packages/
│   ├── shared/         # 共享领域类型、账号状态转移矩阵、WS 与错误协议
│   ├── backend/        # 核心后端 API、WebSocket、SQL 迁移与全部自动化集成测试
│   ├── mock-gateway/   # 规范 2.1 消息网关模拟器（HTTP + SSE + 故障注入控制接口）
│   ├── mock-agent/     # 规范 2.2 Agent 模拟器（/agent/turn + /agent/audit + 脚本化异常）
│   └── frontend/       # React 18 + Vite + Tailwind 操作控制台（5 个完整页面）
├── Dockerfile.services # Node 服务统一多阶段构建镜像（migrate/backend/mock-gateway/mock-agent）
├── docker-compose.yml  # 全栈一键编排（PostgreSQL 17 + 迁移 + 模拟服务 + 后端 + Nginx 前端）
└── .env.example        # 环境变量模板
```

---

## 快速启动

### 方式一：Docker Compose 一键启动全套服务（推荐）

只需安装 Docker（无需本机安装 Node 或 PostgreSQL）：

```bash
docker compose up --build
# 若本机安装的是独立版 docker-compose：
# docker-compose up --build
```

启动完成后访问控制台：
- **操作控制台前端**：`http://localhost:5173`
- **后端 API / 健康检查**：`http://localhost:3000/api/health`
- **Mock Gateway**：`http://localhost:4001`
- **Mock Agent**：`http://localhost:4002`

> 若本机 `5432` 或 `3000` 端口已被占用，可在启动前复制 `.env.example` 为 `.env` 并调整 `POSTGRES_PORT` / `PORT` / `FRONTEND_PORT`。

### 方式二：本地开发启动

前置条件：Node.js >= 20、npm >= 10、Docker（或本地 PostgreSQL 17）。

```bash
# 1. 复制环境变量
cp .env.example .env

# 2. 安装依赖
npm install

# 3. 启动 PostgreSQL 17
docker compose up -d postgres

# 4. 构建工作区并执行数据库迁移（可重复执行）
npm run build
npm run db:migrate

# 5. 在 4 个终端分别启动各服务
npm run dev:gateway    # 4001
npm run dev:agent      # 4002
npm run dev:backend    # 3000 (或 .env 中的 PORT)
npm run dev:frontend   # 5173 (自动代理 /api 和 /ws 至后端)
```

---

## 预置数据与快速体验

数据库迁移后会自动预置：
- **控制台用户**：
  - `admin / admin`（管理员，全部读写权限）
  - `viewer / viewer`（只读用户，隐藏全部写操作按钮，直调写接口返回 `403 FORBIDDEN`）
- **服务账号**：`acc-1` ~ `acc-6`（初始状态 `idle`，`platformUserId = null`）

### 推荐演示路径
1. 打开 `http://localhost:5173`，使用 `admin / admin` 登录，右上角显示 **「WS 已连接」**。
2. 在 **账号列表** 将 `acc-1`、`acc-2`、`acc-3` 点击 **「重连」** 变为 `online`。
3. 进入 **群组管理 → 新建群组**，选 `acc-1` 为群主、勾选 `acc-2` 和 `acc-3`（`acc-2` 自动提权为 `admin`）。
4. 进入该群详情页：
   - 实时发消息观察 `queued → accepted → sent` 状态流转与游标分页。
   - 打开 **Agent: 已开启**，然后向 Mock Gateway 注入一条外部用户消息（替换 `<gatewayGroupId>` 为群详情页顶部显示的 `gatewayGroupId`）：
     ```bash
     curl -X POST http://localhost:4001/_control/emit-external-message \
       -H 'Content-Type: application/json' \
       -d '{"groupId":"<gatewayGroupId>","senderPlatformUserId":"ext_demo","text":"你好，请帮我介绍一下群规则"}'
     ```
   - 页面会实时收到外部消息、触发 Agent 自动回复，点击右侧 **最近 Agent Runs** 可进入 **Agent 运行详情页** 逐步查看工具调用、审计结论与原始响应。
5. 进入 **定时序列**，新建序列并填写 `vars` / `stepVars`，点击 **「预检并启动」** 查看每步变量解析结果与来源，确认启动后实时观察各步排期与执行状态。

### 界面演示截图

**1. 群详情实时时间线、Agent 自动回复与定时序列发出效果**

![群详情实时时间线与 Agent 运行效果](docs/images/group-detail-demo.jpg)

**2. 定时序列配置与 `vars` / `stepVars` 按步变量覆盖**

![定时序列配置与变量覆盖](docs/images/sequence-config.png)

---

## 环境变量说明

| 变量名 | 默认值 | 说明 |
|---|---|---|
| `PORT` | `3000` | 后端监听端口 |
| `DATABASE_URL` | `postgres://postgres:postgres@localhost:5432/kapibala` | PostgreSQL 连接串 |
| `GATEWAY_URL` | `http://localhost:4001` | 消息网关地址 |
| `AGENT_URL` | `http://localhost:4002` | Agent 服务地址 |
| `JWT_SECRET` | `dev-secret-change-in-production` | Access Token 签名密钥 |
| `AGENT_TURN_TIMEOUT_MS` | `12000` | Agent 单轮 `/agent/turn` 超时毫秒数（10–15s） |
| `POSTGRES_PORT` | `5432` | Docker Compose 映射的宿主机 PG 端口 |
| `FRONTEND_PORT` | `5173` | Docker Compose 映射的宿主机前端端口 |
| `GATEWAY_PORT` | `4001` | Docker Compose 映射的 Mock Gateway 端口 |
| `AGENT_PORT` | `4002` | Docker Compose 映射的 Mock Agent 端口 |
| `COOKIE_SECURE` | `false` | 是否为 Refresh Cookie 启用 `Secure` 标记（HTTPS 生产环境建议 `true`） |

---

## 运行自动化测试

确保 PostgreSQL 正在运行（且 `.env` 或环境变量已配置 `DATABASE_URL`）：

```bash
npm run typecheck
npm run build
npm test
```

自动化测试会自动使用独立的 `kapibala_test` 测试库（不污染主库），覆盖 **47 个用例（10 个测试套件）**：
- `mock-gateway`：账号/群/邀请/提权/踢人/退群、发送不按 `clientMsgId` 去重、429/504/503、SSE 历史回放。
- `mock-agent`：4 工具 JSON Schema 严格校验（`400 TOOLS_INVALID`）、脚本化异常与审计端点。
- `backend`：
  - `a0-foundation.test.ts`：幂等迁移、schema 落后拒绝启动、`/api/health`、统一错误体、转移矩阵。
  - `b3-auth.test.ts`：15 分钟 token、HttpOnly refresh cookie 轮换、旧 token 重放连坐吊销整条会话、`logout` 立即失效、重启保持。
  - `a1-accounts-ws.test.ts`：并发 CAS 竞争（200/409）、非法转移、终态原子级联、`rate_limited` 自动恢复与重启恢复、WS 鉴权与 `sinceSeq` 断线补齐。
  - `a2-gateway-messages.test.ts`：S1–S4、504 落地防双发与未落地单次重试、并发写入游标分页稳定性、DB 写失败 `inconsistency` 告警。
  - `a3-b2-groups.test.ts`：建群校验、`INVITE_NOT_READY` / `INVITE_EXPIRED` 重试、`JOIN_TIMEOUT`、`leave-all` 非群主优先与部分失败对账。
  - `a5-agent.test.ts`：默认多轮调用与待处理消息合批、S5 幂等重试不复审不双发、S6 坏 JSON/围栏/未知工具/`POLICY_DENIED`/审计 3 次失败阻断、重启沿原 `runId` 续跑。
  - `b1-sequences.test.ts`：S7 并发互斥（201/409）、S8 变量预检定位 `stepIndex` 和 `key`、空字符串语义与 `varSources`、缺失角色跳过、限流顺延、重启防雪崩。
  - `review-fixes.test.ts`：覆盖全部稳定性与边界回归（旧回流防误匹配、SSE 乱序防复活与 DLQ 重放、租约到期自动恢复、跨实例严格单调递增 WS 推送、断线 57 条完整补发、踢人对账 503 待确认与恢复、schema 升级水位对齐等）。
