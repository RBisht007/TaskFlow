# Database design

PostgreSQL is the authoritative store for tenant identity, API keys, job state, execution attempts,
scheduled work, transactional outbox events, and webhook delivery history. Redis is an operational
index and coordination layer; it is not the source of truth for job or schedule state.

## Entities and relationships

```mermaid
erDiagram
    TENANTS ||--o{ API_KEYS : owns
    TENANTS ||--o{ JOBS : owns
    TENANTS ||--o{ IDEMPOTENCY_RECORDS : owns
    TENANTS ||--o{ OUTBOX_EVENTS : owns
    TENANTS ||--o{ WEBHOOK_ENDPOINTS : owns
    TENANTS ||--o{ SCHEDULES : owns
    JOBS ||--o{ JOB_ATTEMPTS : records
    JOBS ||--o{ IDEMPOTENCY_RECORDS : associates
    OUTBOX_EVENTS ||--o{ WEBHOOK_DELIVERIES : triggers
    WEBHOOK_ENDPOINTS ||--o{ WEBHOOK_DELIVERIES : receives
    WEBHOOK_DELIVERIES ||--o{ WEBHOOK_DELIVERY_ATTEMPTS : records

    TENANTS {
        uuid id PK
        string slug UK
        string name
        boolean is_active
        timestamptz created_at
    }
    API_KEYS {
        uuid id PK
        uuid tenant_id FK
        string key_hash UK
        string role
        timestamptz expires_at
        timestamptz revoked_at
    }
    JOBS {
        uuid id PK
        uuid tenant_id FK
        string queue_name
        string status
        integer priority
        jsonb payload
        jsonb result
        string idempotency_key
        timestamptz available_at
        string locked_by
        timestamptz locked_at
        timestamptz dispatched_at
    }
    JOB_ATTEMPTS {
        uuid id PK
        uuid job_id FK
        integer attempt_number
        string status
        string worker_id
        timestamptz started_at
        timestamptz finished_at
        text error_message
        jsonb result
    }
    IDEMPOTENCY_RECORDS {
        uuid id PK
        uuid tenant_id FK
        string key
        string request_hash
        uuid job_id FK
        jsonb response
        timestamptz expires_at
    }
    OUTBOX_EVENTS {
        uuid id PK
        uuid tenant_id FK
        string event_type
        uuid aggregate_id
        jsonb payload
        string status
        integer attempts
        timestamptz available_at
        timestamptz locked_at
        timestamptz published_at
    }
    WEBHOOK_ENDPOINTS {
        uuid id PK
        uuid tenant_id FK
        string url
        string secret_ref
        jsonb event_types
        boolean enabled
    }
    WEBHOOK_DELIVERIES {
        uuid id PK
        uuid endpoint_id FK
        uuid event_id FK
        string status
        integer attempt_count
        timestamptz next_attempt_at
        timestamptz locked_at
        integer response_status
        timestamptz delivered_at
    }
    WEBHOOK_DELIVERY_ATTEMPTS {
        uuid id PK
        uuid delivery_id FK
        timestamptz attempted_at
        integer response_status
        text error
        integer duration_ms
    }
    SCHEDULES {
        uuid id PK
        uuid tenant_id FK
        string name
        string queue_name
        string cron_expression
        string timezone
        jsonb payload
        boolean enabled
        timestamptz next_run_at
        timestamptz last_run_at
    }
```

The SQLAlchemy definitions are in `src/taskflow/db/models.py`; schema evolution is handled by
`migrations/versions/`. The current chain is `0001_initial_schema`,
`0002_reliability`, `0003_scheduled_dispatch`, and `0004_api_webhooks`.

## Table responsibilities and constraints

| Entity | Purpose | Important constraints |
| --- | --- | --- |
| `tenants` | Tenant identity and activation state | Unique slug |
| `api_keys` | Hashed API credentials, roles, expiry, and revocation | Unique hash; role limited to admin/operator/viewer |
| `jobs` | Durable request, scheduling, ownership, result, and terminal state | Tenant-scoped idempotency key uniqueness; status check |
| `job_attempts` | Auditable per-execution state and errors | Unique `(job_id, attempt_number)`; status check |
| `idempotency_records` | Optional request hash/response ledger with expiry | Unique `(tenant_id, key)`; job reference set null on deletion |
| `outbox_events` | Durable intent to publish queue or dead-letter events | Status check; indexed claim and stale-lock paths |
| `schedules` | Recurring schedule definition and next occurrence | Unique `(tenant_id, name)` |
| `webhook_endpoints` | Tenant-owned URL, secret reference, and event filter | Tenant/enabled query index; secrets are references, not values |
| `webhook_deliveries` | Endpoint-specific durable delivery state | Unique `(endpoint_id, event_id)`; status check |
| `webhook_delivery_attempts` | Each HTTP attempt and response/error | Non-negative duration |

Tenant-owned resources reference `tenants.id` and use cascading deletion. API handlers include the
authenticated tenant ID in selects, updates, and inserts; a foreign tenant sees an absent resource,
not another tenant's record. Attempt and delivery history is reached through the owning job,
delivery, or endpoint and follows those parents' lifecycle.

## Indexing and query paths

- `jobs(tenant_id, status, available_at)` supports tenant job lists and due work.
- `jobs(queue_name, status, priority)` and `jobs(queue_name, status, dispatched_at)` support
  queue status and dispatch reconciliation.
- `jobs(status, locked_at)` supports stale running-job recovery.
- `job_attempts(job_id, started_at)` supports ordered attempt history.
- `outbox_events(status, available_at)` and `(status, locked_at)` support ready and expired claims;
  `(tenant_id, aggregate_id)` supports event ownership lookups.
- `schedules(enabled, next_run_at)` supports schedule recovery and due scans.
- `webhook_deliveries(status, next_attempt_at)` and `(status, locked_at)` support due and expired
  delivery claims.
- API keys, endpoint/schedule enablement, and idempotency expiry have indexes for their lookup
  paths. Unique constraints supply their own indexes.

## Transaction boundaries and data flow

1. **Submit job:** the API inserts the tenant-owned job and `job.queued` outbox row in one database
   transaction. A request cannot commit one without the other.
2. **Publish:** an outbox process claims ready rows with row locking and `SKIP LOCKED`, commits the
   claim, publishes to Redis, then records `published`. A crash between Redis and the final update
   can create a duplicate stream message.
3. **Execute:** a worker locks and claims the durable job, writes a `JobAttempt`, and commits before
   invoking the handler. Completion or failure transitions job and attempt state in a transaction.
   The Redis message is acknowledged only after the outcome is recorded.
4. **Retry:** failure records an attempt and makes the job available again at a future `available_at`.
   The scheduler reindexes it in Redis; exhausted work creates a dead-letter outbox event.
5. **Webhook:** eligible tenant event/endpoint pairs create unique delivery rows. Claim, attempt
   history, retry state, and final delivery state are durable and independently addressable.

## Portability and verification

Production migrations target PostgreSQL (UUID, JSONB, row locks, `SKIP LOCKED`, and PostgreSQL
indexes). SQLite is used for fast API integration tests with a test-only JSONB compilation shim and
JSON function registration. It does not validate PostgreSQL-specific locking or planner behavior.
Live migration upgrade/downgrade and multi-connection transaction behavior must still be run
against PostgreSQL in an infrastructure-enabled environment.
