# TaskFlow

TaskFlow is a modular distributed task and webhook processing platform.

## Status

Phases 1 through 6 provide the project foundation, durable jobs, Redis queues, workers, retries,
scheduling, and dead-letter routing. Phase 7 adds tenant-scoped REST APIs, API-key authentication,
RBAC, rate limiting, and signed asynchronous webhooks. Live PostgreSQL, Redis, and Docker
verification remains outstanding in this environment; local database/API checks use SQLite and
Redis behavior uses fakeredis. Phase 7 unit, API integration, and tenant-isolation checks pass;
Phase 8 has not started.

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
