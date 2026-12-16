# API v1, authentication, and webhooks

Apply Alembic migrations through `0004_api_webhooks` before using the API:

```powershell
alembic upgrade head
```

The REST API is rooted at `/api/v1`. Send an `X-API-Key` header to protected endpoints. API
keys are returned once when issued and only their SHA-256 hashes are persisted. Store the
returned value in a secret manager; do not log it or put it in source control. Initial tenant
and administrator-key provisioning is an operator task using `Tenant` and
`taskflow.api.auth.issue_api_key` from a trusted provisioning process. The Compose stack also
provides `python -m taskflow.provision --tenant-slug <slug> --tenant-name <name>` to create the
first tenant and print its administrator key once.

## Roles

| Role | Permissions |
| --- | --- |
| `viewer` | Read jobs, queues, workers, schedules, the DLQ, webhook history, and metrics |
| `operator` | Viewer access plus job submission/cancellation, schedule creation/cancellation, and DLQ replay |
| `admin` | Operator access plus webhook and API-key management |

Every tenant-owned database read and mutation is scoped by the tenant identified by the
authenticated key. Jobs and schedules are created with a transactional outbox event. Collection
endpoints use `limit` (1-100) and `offset` pagination and return `items`, `total`, `limit`, and
`offset`. Invalid requests receive a 422 response. Rate limiting uses an atomic Redis counter per
tenant and minute; the default limit is 120 requests per minute and can be changed with
`API_RATE_LIMIT_PER_MINUTE`.

## Endpoints

| Method and path | Purpose |
| --- | --- |
| `GET /health/live`, `GET /api/v1/health/live` | Process liveness |
| `GET /health/ready`, `GET /api/v1/health/ready` | PostgreSQL and Redis readiness |
| `POST /api/v1/jobs`, `GET /api/v1/jobs`, `GET /api/v1/jobs/{id}` | Submit and inspect jobs |
| `GET /api/v1/jobs/{id}/attempts`, `POST /api/v1/jobs/{id}/cancel` | Job history and cancellation |
| `GET /api/v1/queues`, `GET /api/v1/queues/{name}` | Tenant-scoped queue counts |
| `GET /api/v1/workers` | Workers currently executing this tenant's jobs |
| `GET /api/v1/scheduler/schedules`, `POST /api/v1/scheduler/schedules` | List and create recurring schedules |
| `DELETE /api/v1/scheduler/schedules/{id}` | Disable a recurring schedule |
| `GET /api/v1/dlq`, `POST /api/v1/dlq/{id}/replay` | Inspect and replay failed jobs |
| `GET /metrics` | Public Prometheus scrape endpoint; restrict access at the network boundary |
| `GET /api/v1/metrics` | Authenticated Prometheus exposition endpoint for API clients |
| `GET /api/v1/webhooks`, `POST /api/v1/webhooks` | List and create webhook endpoints |
| `DELETE /api/v1/webhooks/{id}` | Disable a webhook endpoint |
| `GET /api/v1/webhooks/{id}/deliveries` | Paginated webhook attempt history |
| `GET /api/v1/api-keys`, `POST /api/v1/api-keys` | List keys or issue a new key |
| `POST /api/v1/api-keys/{id}/revoke` | Revoke a tenant API key |

Job and schedule payloads must include a non-empty `task_type`. An idempotency key is optional
on job submission and is unique within a tenant. Replaying a DLQ item creates a new job with the
same payload; it does not mutate or erase the failed job's history.

## Webhook delivery

Webhook endpoint URLs must use HTTPS and cannot include URL credentials or target localhost or
literal non-public IP addresses. A `secret_ref` is the name of an environment variable that
contains the signing secret. The asynchronous delivery worker resolves it at send time, requires
at least 32 bytes, and never stores or returns the secret value. For example, configure
`TASKFLOW_HOOK_SECRET` in the worker's secret store and use that exact name as `secret_ref`.

Run one or more delivery workers separately from the API:

```powershell
python -m taskflow.webhooks.delivery
```

The worker discovers newly eligible outbox events, records endpoint-specific delivery state, and
sends the exact JSON request bytes with `X-TaskFlow-Event`, `X-TaskFlow-Event-Id`, and
`X-TaskFlow-Signature: sha256=<hex HMAC-SHA256>`. The signature is calculated over the request
body with the endpoint's secret. Redirects are disabled. Non-2xx responses and transport or
secret-resolution failures are persisted in attempt history and retried with capped exponential
backoff; after the configured attempt limit the delivery is marked failed. Delivery is at least
once, so webhook consumers should deduplicate by event ID. Restrict worker egress to trusted
public webhook destinations at the network layer.

`WEBHOOK_*` environment variables configure polling, batch size, request timeout, claim expiry,
retry base/cap, and maximum attempts. Delivery history includes each HTTP response code or
failure and elapsed milliseconds.

## React dashboard

The standalone React, TypeScript, Vite, and Tailwind dashboard is in `frontend/`. Start the API
at `http://127.0.0.1:8000`, then run:

```powershell
cd frontend
npm ci
npm run dev
```

Vite proxies `/api` to the local API. The dashboard requests readiness, jobs and job-attempt
details, queues and queue details, active workers, the DLQ, recurring schedules, and the
Prometheus exposition endpoint. Job submission/cancellation, DLQ replay, and schedule
create/cancel actions use the corresponding operator endpoints. The API key is held in browser
session storage only and sent using `X-API-Key`; disconnecting clears it. For a separately hosted
API, configure `VITE_API_BASE_URL` and allow the dashboard origin in the API's CORS policy.

Validate frontend types, the frontend/API request contract, and the production bundle with
`npm run typecheck`, `npm test`, and `npm run build`. The backend ASGI integration checks for
these endpoint families run with `pytest tests/test_api.py`.
