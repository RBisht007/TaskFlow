# TaskFlow Master Project Instructions

## Project goal

Build a production-oriented, modular distributed task and webhook platform using FastAPI,
PostgreSQL, Redis, React, Docker Compose, Prometheus, Grafana, and GitHub Actions.

## Delivery rules

- Inspect existing workspace files before every implementation step.
- Build in the ten phases defined below. Finish and verify each phase before starting the next.
- Maintain the development checklist and update it after meaningful verification.
- Use typed, modular, readable code and preserve existing behavior.
- Do not add fake implementations, placeholder metrics, seed-only success claims, or simulated results.
- Never overwrite existing files without inspecting and understanding them.
- Ask before destructive or external actions.
- Prefer established project patterns and minimal focused dependencies.
- Add tests for behavior introduced or fixed; no tests should merely restate constants.
- Run the smallest relevant validation first, then broader checks.
- Update directly related documentation with implementation changes.

## Implementation phases

1. Project foundation and environment setup
2. Database models and migrations
3. Redis queue implementation
4. Worker system
5. Reliability and fault tolerance
6. Scheduler and retries
7. APIs, authentication, and webhooks
8. React dashboard
9. Monitoring and Docker
10. Testing, documentation, and final review

## Proposed structure

```text
taskflow/
  src/taskflow/
    api/
    core/
    db/
    queue/
    workers/
    scheduler/
    outbox/
    webhooks/
    monitoring/
  frontend/
  migrations/
  tests/
    unit/
    integration/
    concurrency/
    e2e/
  docs/
  .github/workflows/
  docker/
```

## Architecture decisions

- FastAPI provides the API and health endpoints.
- SQLAlchemy 2.x async with PostgreSQL provides durable jobs and transactional outbox records.
- Redis provides queues, leases, coordination, and retry scheduling.
- Workers use explicit leases and idempotency keys to tolerate crashes and duplicate delivery.
- The scheduler owns due-work transitions; workers do not depend on scheduler-side task execution.
- Webhooks use the transactional outbox and endpoint-specific delivery state.
- Prometheus and Grafana provide metrics and dashboards.
- React is the operator dashboard and calls the typed API.

## Persistence and configuration

- PostgreSQL and Redis configuration comes from environment variables.
- Long-running containers use volumes and health checks.
- Graceful shutdown must stop intake, finish or return leased work, close connections, and exit.
- All secrets belong in environment variables or secret stores, never source control.

## Testing obligations

Test units, integrations, concurrency, and end-to-end flows. Cover worker crashes,
PostgreSQL/Redis interruptions, duplicate delivery, races, outbox recovery, tenant
isolation, stale workers, retries, scheduler behavior, and webhook signatures.
