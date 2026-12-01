# Multi-Account Group Messaging Platform (`kapibala-task`)

A full-stack multi-account group messaging backend, operations console, and mock gateway/agent services built with Node.js, TypeScript, PostgreSQL 17, and React 18.

## Project Structure

- `packages/shared` — Shared domain types, error schemas, WS event types, and account state transition matrix
- `packages/backend` — Core API & WebSocket service (Fastify + PostgreSQL + `pg` SQL migrations)
- `packages/mock-gateway` — External messaging gateway simulator (Task 3)
- `packages/mock-agent` — External tool-use Agent simulator (Task 3)
- `packages/frontend` — React 18 + TypeScript + Vite operations console (Task 9)

## Quick Start

### Prerequisites

- Node.js >= 20
- npm >= 10
- Docker & Docker Compose (or a local PostgreSQL 17 instance)

### 1. Configure environment

```bash
cp .env.example .env
```

### 2. Install dependencies & start PostgreSQL

```bash
npm install
docker compose up -d postgres
```

### 3. Build, run migrations, and verify

```bash
npm run build
npm run db:migrate
npm test
```

### 4. Start backend (Task 1)

```bash
npm run dev:backend
# GET http://localhost:3000/api/health
```
