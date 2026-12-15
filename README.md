# TaskFlow

TaskFlow is a modular distributed task and webhook processing platform.

## Status

Phases 1 through 4 are complete. The repository contains the API foundation, async SQLAlchemy
models, the initial Alembic migration, a Redis Streams queue, and an independent worker runtime.
PostgreSQL, Redis, and Docker are unavailable in the current development environment, so live
infrastructure verification remains outstanding; queue and worker behavior are covered with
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
