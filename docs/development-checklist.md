# TaskFlow Development Checklist

- [x] Phase 1: project foundation and environment setup
- [x] Phase 2: database models and migrations
- [x] Phase 3: Redis queue implementation
- [ ] Phase 4: worker system
- [ ] Phase 5: reliability and fault tolerance
- [ ] Phase 6: scheduler and retries
- [ ] Phase 7: APIs, authentication, and webhooks
- [ ] Phase 8: React dashboard
- [ ] Phase 9: monitoring and Docker
- [ ] Phase 10: testing, documentation, and final review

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

- [x] Nine tenant-aware SQLAlchemy models defined with PostgreSQL UUID/JSONB types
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
