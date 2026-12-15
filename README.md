# TaskFlow

TaskFlow is a modular distributed task and webhook processing platform.

## Status

Phases 1 and 2 are complete. The repository contains the API foundation, async SQLAlchemy
models, and the initial Alembic migration. PostgreSQL and Docker are unavailable in the current
development environment, so live migration execution remains to be verified.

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
