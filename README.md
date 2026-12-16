# TaskFlow

TaskFlow is a multi-tenant task and webhook platform built with FastAPI, PostgreSQL,
Redis Streams, independently managed workers, and a React operations dashboard. It provides
durable job state, at-least-once dispatch, lease-based worker coordination, delayed and recurring
jobs, retry/dead-letter handling, signed webhooks, and Prometheus/Grafana observability.

> **Validation status:** unit, SQLite/fakeredis integration, concurrency, API workflow, and
> browser UI tests run locally. This environment has no Docker CLI/daemon, so live PostgreSQL /
> Redis Compose validation, container builds, and measured 100 / 1,000 / 10,000-job load runs
> remain pending. No benchmark results are claimed.

## Features

- Tenant-scoped API keys with admin/operator/viewer roles, expiration, revocation, and rate limits.
- Idempotent job submission, durable job attempts, cancellation, and paginated API responses.
- Four weighted-priority Redis Streams, consumer groups, pending-message tracking, and recovery.
- Separate worker processes with bounded concurrency, heartbeats, execution leases, fencing tokens,
  graceful draining, and stale-job recovery.
- PostgreSQL transactional outbox publishing to Redis with retryable claims and at-least-once
  delivery.
- Delayed jobs, timezone-aware recurring schedules, capped exponential retry backoff with jitter,
  and a dead-letter stream.
- Endpoint-specific asynchronous webhook delivery with HMAC-SHA256 signatures and attempt history.
- React / TypeScript dashboard, Prometheus metrics, a provisioned Grafana dashboard, Docker Compose,
  and GitHub Actions CI.

## Architecture

The API persists jobs and outbox events atomically in PostgreSQL. Outbox publishers move work into
Redis Streams; workers load authoritative job data from PostgreSQL, then persist attempt outcomes.
Redis also coordinates leases, heartbeats, delayed work, and rate limits. The scheduler rebuilds
Redis indexes from durable PostgreSQL state. Webhook delivery has endpoint-specific durable state.
See [docs/architecture-decisions.md](docs/architecture-decisions.md) for the architecture diagrams
and ADRs, [docs/database-design.md](docs/database-design.md) for the schema, and the internals
guides for [queues](docs/redis-queue.md), [workers](docs/workers.md),
[reliability and recovery](docs/reliability.md), and [scheduling](docs/scheduler.md).

## Prerequisites

- Python 3.12 or newer (the project and CI target Python 3.12).
- Node.js 22 or newer and npm for the dashboard; Playwright browser tests use Chromium.
- Docker Engine with Docker Compose v2 for PostgreSQL, Redis, and the complete deployment stack.
- A PostgreSQL 17-compatible database and Redis 7-compatible server when running the services
  outside Compose.

## Local development

### Backend environment

From the repository root in PowerShell:

```powershell
py -3.12 -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements-dev.txt
Copy-Item .env.example .env
```

Set unique values for `POSTGRES_PASSWORD`, `REDIS_PASSWORD`, `JWT_SECRET` (at least 32
non-placeholder characters), and `GRAFANA_ADMIN_PASSWORD` in `.env`. These values are required by
Compose; never commit `.env` or expose API keys and webhook secrets in logs.

Start the database and Redis, then run migrations and the API:

```powershell
docker compose up -d postgres redis
.venv\Scripts\alembic.exe upgrade head
.venv\Scripts\python.exe -m taskflow.service api
```

In another terminal, launch the worker and the other background processes as needed:

```powershell
.venv\Scripts\python.exe -m taskflow.service worker
.venv\Scripts\python.exe -m taskflow.service scheduler
.venv\Scripts\python.exe -m taskflow.service outbox
.venv\Scripts\python.exe -m taskflow.service webhook
```

Provision an initial tenant and administrator API key from a trusted operator environment:

```powershell
.venv\Scripts\python.exe -m taskflow.provision --tenant-slug local --tenant-name "Local"
```

The key is printed once. Keep it in a secret store or the current shell, and use it in the
dashboard or the `X-API-Key` header.

### Frontend

In a separate terminal:

```powershell
Set-Location frontend
npm ci
npm run dev
```

Open the Vite URL (normally `http://localhost:5173`). The dev proxy forwards `/api` to the local
API at `http://127.0.0.1:8000`. The key stays in the browser tab's session storage and is removed
when disconnected. For a separately hosted API, set `VITE_API_BASE_URL` and configure the API's
CORS policy for the dashboard origin.

## API overview

The API base path is `/api/v1`; protected endpoints require `X-API-Key`. The unversioned health
endpoints remain available for process and dependency checks.

| Area | Routes |
| --- | --- |
| Health | `GET /health/live`, `GET /health/ready`, `GET /api/v1/health/live`, `GET /api/v1/health/ready` |
| Jobs | `POST /api/v1/jobs`, `GET /api/v1/jobs`, `GET /api/v1/jobs/{id}`, `GET /api/v1/jobs/{id}/attempts`, `POST /api/v1/jobs/{id}/cancel` |
| Queues and workers | `GET /api/v1/queues`, `GET /api/v1/queues/{name}`, `GET /api/v1/workers` |
| Schedules | `GET /api/v1/scheduler/schedules`, `POST /api/v1/scheduler/schedules`, `DELETE /api/v1/scheduler/schedules/{id}` |
| Dead letters | `GET /api/v1/dlq`, `POST /api/v1/dlq/{id}/replay` |
| Webhooks and keys | `/api/v1/webhooks`, `/api/v1/api-keys` (see the full route and role details in [docs/api.md](docs/api.md)) |
| Metrics | `GET /metrics` for Prometheus; `GET /api/v1/metrics` for authenticated clients |

Roles are tenant-scoped: viewers read, operators also submit/cancel/replay work, and admins
manage API keys and webhooks. See [docs/api.md](docs/api.md) for request schemas, status codes,
webhook signature handling, and provisioning details.

## Environment variables

`.env.example` is the Compose configuration reference. Defaults below describe application
settings; Compose interpolates database and Redis credentials into service URLs. Required secrets
must be changed before deployment.

| Variable(s) | Default / requirement | Purpose |
| --- | --- | --- |
| `APP_ENV`, `APP_HOST`, `APP_PORT`, `LOG_LEVEL` | `development`, `0.0.0.0`, `8000`, `INFO` | API runtime environment, bind address, port, and log level |
| `METRICS_PORT` | `9100` | Internal metrics listener for background services |
| `DATABASE_URL` | PostgreSQL async URL in `.env.example` | SQLAlchemy application connection |
| `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD` | `taskflow`, `taskflow`, **replace placeholder** | PostgreSQL Compose initialization and connection credentials |
| `REDIS_URL`, `REDIS_PASSWORD` | Redis URL and **replace placeholder** | Redis client URL and Redis Compose authentication |
| `JWT_SECRET`, `JWT_ALGORITHM` | **replace placeholder with 32+ characters**, `HS256` | Secret configuration and signing algorithm setting; API-key authentication uses hashed API keys |
| `WORKER_CONCURRENCY` | `4` | Maximum concurrent handlers per worker process |
| `WORKER_POLL_INTERVAL_SECONDS` | `0.1` | Idle worker polling and transient-error retry delay |
| `WORKER_HEARTBEAT_INTERVAL_SECONDS`, `WORKER_HEARTBEAT_TTL_SECONDS` | `5`, `15` | Worker liveness refresh and expiry |
| `WORKER_EXECUTION_LEASE_SECONDS`, `WORKER_LEASE_RENEW_INTERVAL_SECONDS` | `30`, `10` | Per-job Redis lease and renewal |
| `WORKER_EXECUTION_TIMEOUT_SECONDS`, `WORKER_STALE_AFTER_SECONDS` | `60`, `120` | Handler timeout and durable stale-claim threshold; stale threshold must exceed timeout |
| `WORKER_RECOVERY_IDLE_SECONDS`, `WORKER_RECOVERY_CHECK_INTERVAL_SECONDS` | `30`, `5` | Pending-message reclaim threshold and scan interval |
| `SCHEDULER_POLL_INTERVAL_SECONDS`, `SCHEDULER_RECOVERY_INTERVAL_SECONDS` | `1`, `30` | Due-work polling and index reconciliation cadence |
| `SCHEDULER_LEASE_SECONDS`, `SCHEDULER_BATCH_SIZE` | `30`, `100` | Scheduler coordination lease and due-item batch bound |
| `RETRY_MAX_ATTEMPTS`, `RETRY_BASE_DELAY_SECONDS`, `RETRY_MAX_DELAY_SECONDS`, `RETRY_JITTER_RATIO` | `3`, `1`, `300`, `0.2` | Retry attempt limit, exponential delay base/cap, and jitter fraction |
| `API_RATE_LIMIT_PER_MINUTE` | `120` | Request limit per tenant and minute |
| `WEBHOOK_TIMEOUT_SECONDS`, `WEBHOOK_POLL_INTERVAL_SECONDS`, `WEBHOOK_BATCH_SIZE` | `10`, `1`, `100` | Webhook HTTP timeout, worker polling, and batch size |
| `WEBHOOK_MAX_ATTEMPTS`, `WEBHOOK_RETRY_BASE_SECONDS`, `WEBHOOK_RETRY_MAX_SECONDS`, `WEBHOOK_CLAIM_TIMEOUT_SECONDS` | `8`, `2`, `300`, `60` | Webhook retries, backoff bounds, and expired-claim recovery |
| `GRAFANA_ADMIN_USER`, `GRAFANA_ADMIN_PASSWORD` | `admin`, **replace placeholder** | Grafana local administrator credentials |
| `TASKFLOW_TASKS_MODULE` | unset | Optional trusted module exposing `register_tasks(registry)` for application handlers |
| `TASKFLOW_API_KEY` | unset | Load-test script key; pass via environment or `--api-key` |
| `VITE_API_BASE_URL` | unset (same-origin `/api`) | Optional frontend API origin |
| `TASKFLOW_HOOK_SECRET` (or a configured `secret_ref`) | application-managed, 32+ bytes | Webhook HMAC secret, supplied to the webhook process through a secret store/environment |

Configuration details and per-service overrides are documented in
[docs/workers.md](docs/workers.md), [docs/reliability.md](docs/reliability.md),
[docs/scheduler.md](docs/scheduler.md), [docs/api.md](docs/api.md), and
[docs/monitoring-and-deployment.md](docs/monitoring-and-deployment.md).

## Database migrations

Use the synchronous Alembic migration runner with the configured PostgreSQL URL:

```powershell
.venv\Scripts\alembic.exe upgrade head
.venv\Scripts\alembic.exe current
```

Migrations are under `migrations/versions/`. Offline SQL generation is useful for review but
does not replace applying and verifying migrations against a live PostgreSQL instance:

```powershell
.venv\Scripts\alembic.exe upgrade head --sql
```

## Testing and quality checks

Backend tests use SQLite and fakeredis for deterministic unit/integration behavior, including
injected service interruptions. Tests include a full API submission → outbox → Redis stream →
worker → durable read-back flow. Browser E2E tests exercise authentication, job submission, and
schedule creation in Chromium against the running React SPA with API contract responses
intercepted; they do not claim a live PostgreSQL/Redis browser run.

```powershell
# Repository root
.venv\Scripts\pytest.exe
.venv\Scripts\ruff.exe check .
.venv\Scripts\mypy.exe src tests
.venv\Scripts\python.exe -m build

# Frontend
Set-Location frontend
npm ci
npm run typecheck
npm test
npx playwright install chromium
npm run test:e2e
npm run build
```

The backend tests require no Docker service. Live database/Redis behavior still needs infrastructure
enabled integration runs. The test matrix and requirement review are in
[docs/phase-10-review.md](docs/phase-10-review.md).

## Deployment, monitoring, and load tests

Docker Compose runs PostgreSQL, Redis, schema migration, API, worker, scheduler, outbox publisher,
webhook delivery, frontend, Prometheus, and Grafana. Configure `.env` secrets, validate the
configuration, and start the full stack:

```powershell
Copy-Item .env.example .env
# Replace every required placeholder secret in .env before continuing.
docker compose config --quiet
docker compose up --build -d
docker compose ps
```

Use `docker compose down` to stop the stack while retaining named volumes. Do not use `-v` unless
deleting PostgreSQL, Redis, Prometheus, and Grafana data is intended. Service ports are bound to
loopback by default. This Compose configuration is a deployment starting point, not a complete
internet-facing production security boundary. Review
[docs/monitoring-and-deployment.md](docs/monitoring-and-deployment.md) before deployment.

Once the stack is healthy, provision a **fresh tenant for each run** and set its key in the shell.
For 10,000 jobs, set `API_RATE_LIMIT_PER_MINUTE=20000` in `.env` and recreate the API service first.
The runner only permits the requested sizes 100, 1,000, and 10,000:

```powershell
$env:TASKFLOW_API_KEY = docker compose exec -T api python -m taskflow.provision --tenant-slug load-100 --tenant-name "Load Test 100"
.venv\Scripts\python.exe scripts\load_test.py 100

$env:TASKFLOW_API_KEY = docker compose exec -T api python -m taskflow.provision --tenant-slug load-1000 --tenant-name "Load Test 1000"
.venv\Scripts\python.exe scripts\load_test.py 1000

# After setting API_RATE_LIMIT_PER_MINUTE=20000 and recreating the API:
$env:TASKFLOW_API_KEY = docker compose exec -T api python -m taskflow.provision --tenant-slug load-10000 --tenant-name "Load Test 10000"
.venv\Scripts\python.exe scripts\load_test.py 10000 --wait-timeout 1800
```

Each invocation submits the real `taskflow.noop` handler through the API and waits for durable
terminal job states. Its JSON output contains measured timings, rates, submission latency
percentiles, and job-state counts. It exits nonzero for failed/cancelled jobs or if the wait
deadline expires. Treat results as measurements of this configuration and no-op workload only;
do not infer application-handler throughput from them. **Live runs are pending in the current
environment; no performance numbers are published.**
