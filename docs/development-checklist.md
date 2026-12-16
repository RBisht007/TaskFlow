# TaskFlow Development Checklist

- [x] Phase 1: project foundation and environment setup
- [x] Phase 2: database models and migrations
- [x] Phase 3: Redis queue implementation
- [x] Phase 4: worker system
- [ ] Phase 5: reliability and fault tolerance
- [ ] Phase 6: scheduler and retries (implementation complete; live infrastructure validation pending)
- [ ] Phase 7: APIs, authentication, and webhooks (implementation complete; live infrastructure validation pending)
- [x] Phase 8: React dashboard
- [ ] Phase 9: monitoring and Docker (implementation complete; Docker runtime validation pending)
- [x] Phase 10: testing, documentation, and final review (local validation complete; live infrastructure runs remain pending)

## Phase 1 acceptance

- [x] Workspace inspected
- [x] `.venv` created
- [x] Project configuration created
- [x] Master instructions saved
- [x] Development checklist saved
- [x] API package scaffolded
- [x] Health endpoint tests pass
- [x] Lint and type checks pass

## Phase 2 acceptance

- [x] Ten SQLAlchemy models defined with PostgreSQL UUID/JSONB types
- [x] Constraints and query-path indexes defined for persistence entities
- [x] Async application session factory and synchronous Alembic migration runner configured
- [x] Initial migration added and PostgreSQL offline SQL generation verified
- [x] Model metadata tests pass
- [ ] Live PostgreSQL upgrade/downgrade (PostgreSQL and Docker are unavailable in this environment)

## Phase 3 acceptance

- [x] Async Redis Streams queue with separate critical, high, normal, and low priority streams
- [x] Idempotent consumer-group setup, atomic Lua enqueue/acknowledge operations, and pending tracking
- [x] Configurable weighted priority fairness prevents lower-priority starvation
- [x] Abandoned pending-message recovery and delivery-count tracking
- [x] fakeredis integration tests cover stream operations, Lua scripts, fairness, and recovery
- [x] Full test suite, Ruff lint, and mypy pass
- [x] Live Redis/Docker unavailable locally; fakeredis used for queue integration validation

## Phase 4 acceptance

- [x] Async worker runtime supports separate worker processes and configurable per-process concurrency
- [x] Worker IDs, expiring heartbeats, and live worker discovery
- [x] Explicit task registry dispatches only allow-listed names from message payloads
- [x] Atomic per-job execution leases with monotonic fencing tokens and owner-checked renewal/release
- [x] Lease renewal during execution, graceful stop-intake and drain, and stale pending-message reclaim
- [x] fakeredis unit and concurrency tests cover worker lifecycle, leases, fencing, heartbeat expiry, and recovery
- [x] Full test suite (19 tests), Ruff lint, and mypy pass
- [ ] Live Redis worker smoke test (Redis is unavailable in this environment)

## Phase 5 acceptance

- [x] Reliability migration adds durable job ownership and recoverable outbox claim state
- [x] PostgreSQL outbox publisher uses `SKIP LOCKED`, retries Redis errors, and reclaims stale publishes
- [x] Worker persists job/attempt claims and terminal outcomes before acknowledging messages
- [x] Duplicate messages skip terminal jobs and do not acknowledge jobs with an active owner
- [x] Configurable execution timeouts, stale-worker recovery, and Redis/PostgreSQL retry paths implemented
- [x] fakeredis and database-session test-double cases cover publishing, duplicates, timeouts, and injected Redis/PostgreSQL failures
- [x] Full suite (30 tests), Ruff, mypy, and offline migration upgrade/downgrade SQL pass
- [ ] Live PostgreSQL and Redis integration/fault-injection smoke tests (services unavailable locally)
- [x] Delivery guarantee documented as at-least-once; exactly-once execution is not claimed

## Phase 6 acceptance

- [x] Delayed jobs use Redis ZSET indexes backed by PostgreSQL `available_at` state
- [x] Recurring cron schedules use IANA timezones and timezone-aware occurrence calculation
- [x] Job and recurring schedule cancellation update durable state and remove ZSET entries
- [x] Scheduler index recovery, Redis lease coordination, and PostgreSQL schedule row locking implemented
- [x] Retries use capped exponential backoff with jitter and a configurable total-attempt limit
- [x] Exhausted jobs create transactional dead-letter outbox events routed to a Redis DLQ stream
- [x] Unit, fakeredis integration-style, and multi-scheduler concurrency tests pass
- [x] Full test suite, Ruff, mypy, and offline migration upgrade/downgrade SQL pass
- [ ] Live PostgreSQL and Redis integration/failure-injection tests (services unavailable locally)

## Phase 7 acceptance

- [x] Versioned `/api/v1` job, queue, worker, scheduler, DLQ, metrics, and health endpoints
- [x] Hashed API keys, expiry/revocation, tenant-level RBAC, and tenant-scoped data access
- [x] Strict request validation, idempotent job submission, bounded pagination, and Redis rate limits
- [x] Asynchronous HMAC-SHA256 webhook delivery with environment secret references, attempt history, stale-claim recovery, and capped retries
- [x] Unit, API integration, and cross-tenant isolation tests pass using SQLite and fakeredis
- [x] Full suite (52 tests), Ruff, mypy, and offline migration upgrade/downgrade SQL pass
- [ ] Live PostgreSQL, Redis, and webhook-network integration tests (services are unavailable locally)

## Phase 8 acceptance

- [x] Standalone React, TypeScript, Vite, and Tailwind frontend with its own `package.json`
- [x] System overview reads readiness and live jobs, queue, worker, and dead-letter endpoints
- [x] Jobs list, job details, and execution attempts use the versioned API; submit and cancel use API mutations
- [x] Queue details and active worker status use the queue and worker API responses
- [x] DLQ listing and replay use the backend dead-letter endpoints
- [x] Scheduler list, create, and disable use the recurring schedule endpoints
- [x] Analytics parses real Prometheus exposition returned by `/api/v1/metrics`; no dashboard-side metrics are fabricated
- [x] API key is held in browser session storage, and API errors are surfaced in the relevant view
- [x] Frontend dashboard/API integration tests pass (4 tests); backend ASGI API integration tests pass (9 tests)
- [x] Frontend TypeScript type-check and production Vite build pass
- [x] Dashboard setup and API wiring documented in the README and API guide

## Phase 9 acceptance

- [x] Prometheus instrumentation tracks API latency, job submissions, dispatch, execution time, outcomes, retries, worker health, and webhook delivery
- [x] Prometheus scrapes the public API endpoint and internal background-service metrics endpoints
- [x] Grafana data source and throughput, latency, failures/retries, execution-time, and worker-health dashboard are provisioned
- [x] Backend and frontend Dockerfiles, plus Compose services for PostgreSQL, Redis, API, worker, scheduler, outbox, webhook, frontend, Prometheus, and Grafana
- [x] Persistent data volumes, dependency health checks, non-root application containers, and graceful shutdown periods are configured
- [x] GitHub Actions workflow covers Compose validation/image builds, Python lint/type-check/build/tests, and frontend type-check/build/tests
- [x] Load-test runner and exact 100-, 1,000-, and 10,000-job execution steps are documented; no benchmark values are fabricated
- [x] 54 backend tests, Ruff, mypy, backend wheel build, frontend type-check/build/tests, and YAML/JSON parsing pass locally
- [ ] Docker Compose native validation, Docker image builds, and live service health checks (Docker/Compose are unavailable in this environment)
- [ ] Measured 100-, 1,000-, and 10,000-job runs (services cannot run in this environment)

## Phase 10 acceptance

- [x] Workspace inventory, existing test/doc review, and `.github/copilot-instructions.md` requirements review completed
- [x] Backend suite covers model/auth/API behavior, Redis Streams, retries, worker and scheduler concurrency, tenant isolation, webhook signatures, and injected Redis/PostgreSQL interruptions
- [x] API-to-outbox-to-Redis-to-worker-to-durable-readback E2E flow added and verified
- [x] Outbox expired-claim recovery and crashed-worker pending-message recovery explicitly tested
- [x] Browser E2E tests cover invalid/valid API key session handling, job submission/readback in the dashboard, and recurring schedule creation
- [x] Root README covers local setup, architecture/features, API, environment configuration, deployment, and 100/1,000/10,000 load-test commands without inventing results
- [x] Database design, architecture-decision records, and system/outbox/worker-lifecycle Mermaid diagrams documented; existing API, queue, worker, scheduler, reliability, and deployment guides reviewed
- [x] Final requirement-to-evidence review and runtime validation report added
- [x] Backend: 56 pytest tests pass; Ruff and mypy pass; wheel build succeeds; offline Alembic upgrade/downgrade generation succeeds
- [x] Frontend: 4 Vitest tests pass; TypeScript check and Vite production build pass; 3 Chromium Playwright E2E tests pass
- [ ] Live PostgreSQL/Redis fault-injection tests, Compose validation/image builds, and live service health checks (Docker CLI/daemon unavailable)
- [ ] Measured 100-, 1,000-, and 10,000-job runs (live Docker services unavailable; pending)
