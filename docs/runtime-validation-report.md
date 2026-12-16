# Runtime Validation Report

**Generated:** 2026-12-16  
**Target:** TaskFlow workspace  
**Validation runtime:** Windows, Python 3.14.0 in `.venv`, Node.js v25.9.0

## Summary

| Step | Status | Exit code | Details |
| --- | --- | ---: | --- |
| Application startup | PASS | 0 | Playwright started the Vite dev server and reached `http://127.0.0.1:4173`; backend tests loaded FastAPI through ASGI transports |
| Backend tests | PASS | 0 | 56 tests passed, 0 failed, 0 skipped |
| Frontend unit/integration tests | PASS | 0 | 4 Vitest tests passed |
| Browser E2E | PASS | 0 | 3 Chromium flows passed |
| Ruff | PASS | 0 | `ruff check .` |
| mypy | PASS | 0 | `mypy src tests` |
| Backend package | PASS | 0 | `python -m build` produced sdist and wheel |
| Frontend typecheck/build | PASS | 0 | `npm run typecheck` and `npm run build` |
| Alembic offline SQL | PASS | 0 | Offline upgrade to head and downgrade generation |
| Live infrastructure | UNVERIFIED | n/a | Docker CLI is unavailable; live PostgreSQL, Redis, Compose, images, and health checks were not run |
| Load tests | UNVERIFIED | n/a | 100, 1,000, and 10,000 real service runs remain pending; no results are claimed |

The backend pytest run emitted deprecation warnings from the installed pytest-asyncio / Python
3.14 combination. They did not cause test failures. CI is configured for Python 3.12; Python 3.12
was not installed in this environment.

## Per-capability environment and verdict

```yaml
environment:
  docker: UNAVAILABLE — Get-Command docker found no Docker CLI; docker info could not run
  node: AVAILABLE — v25.9.0
  playwright: AVAILABLE — npx playwright install --with-deps chromium exited 0; Chromium downloaded
  infra-tier: FALLBACK(SQLite/fakeredis) — Docker CLI unavailable; live service fidelity is unverified
  browser-tier: PRIMARY(Playwright) — Chromium installed and browser flows executed
startup: PASS — Playwright webServer launched Vite at http://127.0.0.1:4173; FastAPI API tests used ASGI transports
integration: PASS — exit_code: 0, passed: 56, failed: 0, skipped: 0; SQLite, fakeredis, injected failure paths; PostgreSQL-specific behavior remains unverified
e2e: PASS — exit_code: 0, passed: 3 browser tests; API-key connect/disconnect, job submit/readback, schedule create/readback; browser API responses were intercepted
overall: NEEDS_SIGNOFF — local backend, frontend, concurrency, and browser validation passed; live PostgreSQL/Redis/Compose and measured load runs remain pending
```

Docker and Node.js were evaluated independently. Docker unavailability caused use of SQLite/fakeredis
for the integration tier; it did not reduce the browser tier. Playwright was installed and all
three browser flows ran.

## Coverage and evidence

| Concern | Evidence |
| --- | --- |
| Worker crash and abandoned delivery | `test_worker_recovers_abandoned_message_while_queue_remains_busy` simulates a consumer that dies after reading; the new worker claims and acknowledges the pending entry |
| Stale durable worker | `test_durable_claim_leaves_active_duplicate_pending_and_recovers_stale_worker` |
| Redis interruption | `test_worker_recovers_after_redis_read_outage`; outbox Redis failure and retry coverage in `test_reliability.py` |
| Database interruption | `test_worker_recovers_after_postgres_claim_outage`; publisher recovery after the database update fails in `test_outbox_recovers_from_database_outage_after_redis_publish` |
| Duplicate delivery and race | Duplicate worker message coverage in `test_workers.py`; concurrent lease acquisition and multi-scheduler dispatch coverage |
| Outbox crash/recovery | New `test_outbox_reclaims_expired_publishing_claim_after_publisher_crash` plus Redis/DB publish-gap coverage |
| Tenant isolation | Cross-tenant job, schedule, webhook, queue, worker, metrics, and dead-letter API assertions in `test_api.py` |
| Webhook signature and recovery | HMAC-SHA256 verification, retry history, and expired final-claim tests in `test_api.py` |
| Backend end-to-end | New `test_end_to_end_job_submission_outbox_worker_completion`: API request → SQLite transaction → Redis stream → durable worker attempt → API readback |
| Browser end-to-end | `frontend/e2e/auth.spec.ts`, `jobs.spec.ts`, and `schedules.spec.ts`; Vite server is real, API responses are intercepted |

The SQLite and fakeredis cases do not prove PostgreSQL locking semantics, Redis server behavior,
container health, network webhook delivery, or production performance. Do not treat them as
substitutes for the pending infrastructure runs.

## Commands executed

- `.venv\Scripts\python.exe -m pytest`
- `.venv\Scripts\ruff.exe check .`
- `.venv\Scripts\mypy.exe src tests`
- `.venv\Scripts\python.exe -m build`
- `.venv\Scripts\alembic.exe upgrade head --sql`
- `.venv\Scripts\alembic.exe downgrade 0001_initial:base --sql`
- `npm ci`, `npm run typecheck`, `npm test`, `npm run test:e2e`, `npm run build` (from `frontend/`)
- `npx playwright install --with-deps chromium`

## Pending infrastructure validation

In an environment with Docker Engine and Compose v2, run the live upgrade/downgrade checks, Compose
configuration validation, image builds, service readiness and fault-injection flows, then execute
the documented 100 / 1,000 / 10,000-job load tests. Capture measured output before publishing any
performance numbers.
