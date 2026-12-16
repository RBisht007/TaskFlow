# TaskFlow

TaskFlow is a modular distributed task and webhook processing platform.

## Status

Phases 1 through 7 provide the project foundation, durable jobs, Redis queues, workers, retries,
scheduling, dead-letter routing, tenant-scoped REST APIs, API-key authentication, RBAC, rate
limiting, and signed asynchronous webhooks. Phase 8 adds an isolated React/TypeScript operations
dashboard backed by the versioned API. Live PostgreSQL, Redis, and Docker verification remains
outstanding in this environment; local database/API checks use SQLite and Redis behavior uses
fakeredis.

## Local setup

```powershell
py -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements-dev.txt
pytest
ruff check .
mypy src tests
uvicorn taskflow.main:app --reload
```

Copy `.env.example` to `.env` and adjust local credentials as the infrastructure phases are implemented.

## Database migrations

Start PostgreSQL and configure `DATABASE_URL` in `.env`, then apply the schema:

```powershell
alembic upgrade head
```

The application uses SQLAlchemy's async PostgreSQL driver; Alembic converts that URL to the
synchronous `psycopg` driver for migrations. Generate offline SQL without a database using:

```powershell
alembic upgrade head --sql
alembic downgrade 0001_initial:base --sql
```

## Redis queue

The async Redis Streams implementation uses one stream per queue priority and a consumer group
for competing consumers. It provides weighted priority fairness, acknowledgements, pending
message inspection, and recovery of abandoned deliveries. See [docs/redis-queue.md](docs/redis-queue.md)
for the queue API and operational details.

The worker runtime runs independently from the API, uses an explicit allow-listed task registry,
and provides configurable concurrency, heartbeats, execution leases, fencing tokens, and graceful
shutdown. See [docs/workers.md](docs/workers.md) for worker setup and configuration.

The PostgreSQL outbox publisher bridges durable job events to Redis Streams with at-least-once
delivery. Worker duplicate handling and durable completion records make replay safe at the job
state boundary, but not exactly once across external side effects. See
[docs/reliability.md](docs/reliability.md) for operating guarantees, recovery, and limitations.

Delayed and recurring jobs use recoverable Redis Sorted Set indexes backed by PostgreSQL job and
schedule records. Workers coordinate scheduler activity across instances and use capped
exponential retries with jitter before routing exhausted jobs to the dead-letter stream. See
[docs/scheduler.md](docs/scheduler.md) for scheduling, cancellation, recovery, and retry behavior.

The versioned API uses tenant-scoped API keys and a Redis-backed per-tenant rate limit. See
[docs/api.md](docs/api.md) for the endpoint catalog, roles, key provisioning, and webhook worker
operations.

## React dashboard

The standalone React dashboard lives in `frontend/` and proxies `/api` requests to the local API
on `http://127.0.0.1:8000` during development:

```powershell
cd frontend
npm ci
npm run dev
```

Enter a provisioned API key in the dashboard to load tenant-scoped jobs, queues, workers,
schedules, dead letters, and Prometheus metrics. The key stays in the current browser tab's
session storage and is removed when disconnected. Run `npm run typecheck`, `npm test`, and
`npm run build` from `frontend/` to validate the dashboard. See [docs/api.md](docs/api.md) for
the frontend/API integration details.

## Monitoring and Docker

Phase 9 adds Prometheus instrumentation and a provisioned Grafana dashboard, Dockerfiles, and a
Compose stack for PostgreSQL, Redis, the API, workers, scheduler, outbox publisher, webhook service,
frontend, Prometheus, and Grafana. Follow
[docs/monitoring-and-deployment.md](docs/monitoring-and-deployment.md) to configure secrets, run
the stack, provision its first API key, and execute measured 100-, 1,000-, and 10,000-job load
tests. Docker and Docker Compose are not available in the current environment, so live-stack and
benchmark results have not been claimed.
