# Architecture decisions

This document records the architecture choices currently implemented in TaskFlow. Status reflects
the codebase as of Phase 10; these decisions can be superseded by a future, separately reviewed ADR.

## System architecture

```mermaid
flowchart LR
    Operator[Operator / API client] -->|HTTPS + X-API-Key| API[FastAPI API]
    UI[React operations dashboard] -->|Typed REST calls| API
    API -->|Tenant-owned state + outbox transaction| DB[(PostgreSQL)]
    DB -->|Claim ready outbox rows| Publisher[Outbox publisher]
    Publisher -->|At-least-once publish| Redis[(Redis Streams / ZSETs / leases)]
    Redis -->|Priority streams| Worker[Worker processes]
    Worker -->|Claim, attempt, outcome| DB
    Scheduler[Scheduler] -->|Reconcile due work| DB
    Scheduler -->|Delayed and cron indexes| Redis
    DB -->|Eligible event + endpoint| Webhook[Webhook delivery worker]
    Webhook -->|Signed HTTPS delivery| Receiver[Webhook receiver]
    Worker -->|Internal metrics| Prom[Prometheus]
    Scheduler -->|Internal metrics| Prom
    Publisher -->|Internal metrics| Prom
    Webhook -->|Internal metrics| Prom
    API -->|/metrics| Prom
    Prom --> Grafana[Grafana dashboards]
```

## Outbox and queue publication

```mermaid
sequenceDiagram
    participant Client
    participant API
    participant PG as PostgreSQL
    participant Outbox as Outbox publisher
    participant Redis
    participant Worker

    Client->>API: Submit job + idempotency key
    API->>PG: BEGIN; insert job and job.queued outbox event
    PG-->>API: COMMIT
    API-->>Client: 202 + job ID
    Outbox->>PG: Claim pending / expired event (SKIP LOCKED)
    PG-->>Outbox: Event claim
    Outbox->>Redis: XADD priority stream
    Redis-->>Outbox: Stream entry ID
    Outbox->>PG: Mark event published + job dispatched
    Redis->>Worker: Consumer-group delivery
    Worker->>PG: Load and claim authoritative job record
    Note over Outbox,Redis: Crash after XADD but before publish-state commit can redeliver
    Note over Worker,PG: Duplicate stream messages are guarded by durable job state
```

## Worker lease and retry lifecycle

```mermaid
stateDiagram-v2
    [*] --> Queued
    Queued --> Leased: Worker acquires per-job lease and fencing token
    Leased --> Running: Durable job + attempt claim committed
    Running --> Succeeded: Handler succeeds; persist outcome; acknowledge
    Running --> FailedAttempt: Handler error, timeout, or process crash
    FailedAttempt --> RetryScheduled: Attempts remain; persist available_at
    RetryScheduled --> Queued: Scheduler indexes due job
    FailedAttempt --> DeadLetterPending: Attempt limit reached; write DLQ outbox event
    DeadLetterPending --> DeadLettered: Outbox publisher writes DLQ stream entry
    Running --> Stale: Heartbeat / durable claim expires
    Stale --> FailedAttempt: Replacement worker closes stale attempt
    Succeeded --> [*]
    DeadLettered --> [*]
```

The Redis lease is owner-checked and increments a monotonic fencing counter for each acquisition.
Handlers receive the token in `TaskContext`; external systems must enforce it themselves if they
need stale-write rejection. This platform's guarantee is at-least-once, not exactly-once execution.

## ADR-001: PostgreSQL is the durable source of truth

- **Status:** Accepted.
- **Decision:** Store tenant, job, attempt, schedule, outbox, and webhook state in PostgreSQL.
- **Context:** Queue transports and process memory cannot safely represent durable work after
  process or infrastructure failure.
- **Consequences:** State transitions and ownership are auditable and recoverable. PostgreSQL is
  required for the production runtime; SQLite integration tests are a convenience, not parity.

## ADR-002: Redis is transport and coordination, not durable business state

- **Status:** Accepted.
- **Decision:** Use Redis Streams for dispatch, Sorted Sets for due indexes, and expiring keys/Lua
  operations for coordination and rate limits. Rebuild recoverable indexes from PostgreSQL.
- **Context:** Queue latency and multi-process coordination are useful, but PostgreSQL must retain
  the authoritative job lifecycle.
- **Consequences:** Redis loss can delay dispatch until reconciliation; Redis messages can duplicate.
  Consumers must claim durable records and handlers must be idempotent.

## ADR-003: Transactional outbox with at-least-once delivery

- **Status:** Accepted.
- **Decision:** Persist each enqueue intent with its job, publish asynchronously, and retry stale or
  failed claims.
- **Context:** A direct PostgreSQL + Redis dual write cannot atomically commit both systems.
- **Consequences:** The outbox closes the lost-intent gap, but a crash after Redis accepts a message
  and before PostgreSQL records publication can produce duplicate messages. Exactly-once effects
  across external systems are not promised.

## ADR-004: Tenant scope is derived from hashed API credentials

- **Status:** Accepted.
- **Decision:** Authenticate `X-API-Key` by its SHA-256 hash, resolve tenant and role, and apply
  tenant filters on each protected data operation.
- **Context:** API clients need scoped access and revocable/expiring credentials without storing
  plaintext keys.
- **Consequences:** Raw keys are returned only at issuance and must be retained by the operator.
  The application must keep tenant predicates on every tenant-owned query; API key authentication
  is distinct from the JWT secret setting retained for configuration compatibility.

## ADR-005: Explicit worker leases and durable claim state

- **Status:** Accepted.
- **Decision:** Workers acquire a Redis job lease and persist a PostgreSQL owner/attempt before
  running a registered handler. Lease renewals and releases compare owner and fencing token.
- **Context:** Duplicate delivery, slow handlers, and process pauses can otherwise cause concurrent
  execution or stale workers overwriting new ownership.
- **Consequences:** Workers can reclaim stale execution after configured timeouts. Side effects
  outside PostgreSQL/Redis still require handler idempotency and destination-side fencing.

## ADR-006: Scheduler owns due-work transitions and retries

- **Status:** Accepted.
- **Decision:** PostgreSQL stores `available_at`, recurrence rules, and next-run times; the scheduler
  reconciles Redis indexes and creates recurring jobs transactionally with outbox events.
- **Context:** Due work must recover after Redis index loss and duplicate schedulers must not create
  duplicate occurrences.
- **Consequences:** Scheduler coordination uses a Redis lease and PostgreSQL row locking. The
  scheduler dispatches and reindexes work; workers execute it.

## ADR-007: Webhook delivery is an endpoint-specific outbox consumer

- **Status:** Accepted.
- **Decision:** Materialize one delivery per eligible `(endpoint, event)`, sign canonical request
  bytes with HMAC-SHA256, and persist each attempt and retry.
- **Context:** A single event can target multiple endpoints with different secrets, status, and
  retry histories.
- **Consequences:** Delivery is at least once; receivers deduplicate by event ID. Secret values are
  resolved from environment/secret stores, and URL/network egress controls remain operational
  responsibilities.

## ADR-008: API and dashboard remain independently deployable

- **Status:** Accepted.
- **Decision:** Keep the React/Vite dashboard as a separate frontend and communicate through the
  versioned REST API.
- **Context:** The UI and backend have independent build/test cycles and should not rely on
  in-process imports.
- **Consequences:** Browser tests verify real browser navigation and interactions with controlled
  API-contract responses; backend integration/E2E tests separately verify persistence and worker
  flows. Deployment must configure the API origin and CORS when not using the same-origin proxy.
