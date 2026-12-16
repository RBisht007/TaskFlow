# Monitoring, Docker, and load testing

## Run the complete stack

Docker Engine and the Docker Compose v2 plugin are required. Copy `.env.example` to `.env` and
replace each `replace-with-...` value with a different generated secret. For example, generate a
URL-safe password with:

```powershell
Copy-Item .env.example .env
python -c "import secrets; print(secrets.token_urlsafe(32))"
```

Set `POSTGRES_PASSWORD`, `REDIS_PASSWORD`, `JWT_SECRET`, and `GRAFANA_ADMIN_PASSWORD` in `.env`.
The Compose file binds the API, frontend, Prometheus, and Grafana to loopback only; do not treat
these development ports as an internet-facing deployment. PostgreSQL and Redis are private to the
Compose network. Their database and Redis data, along with Prometheus and Grafana data, use named
volumes.

Validate the rendered Compose model and start the services:

```powershell
docker compose config --quiet
docker compose up --build -d
docker compose ps
```

Compose applies the Alembic schema before starting the API and background processes. PostgreSQL
and Redis health checks gate dependent services. The API uses `/health/ready`; workers, scheduler,
outbox publisher, and webhook service expose process-health metrics on their internal metrics
port. `docker compose stop` sends the normal termination signal and allows workers to stop intake
and drain in-flight work before their grace period expires. `docker compose down` retains named
data volumes; do not add `-v` unless you intend to delete that data.

Create a tenant and its initial administrator key once, after the API is healthy:

```powershell
$env:TASKFLOW_API_KEY = docker compose exec -T api python -m taskflow.provision --tenant-slug load-test --tenant-name "Load Test"
```

The command prints the raw API key once. Keep it in the current shell or a secret manager; do not
commit it or paste it into logs. Visit `http://127.0.0.1:8080` for the dashboard, `http://127.0.0.1:3000`
for Grafana, and `http://127.0.0.1:9090` for Prometheus. Grafana credentials come from
`GRAFANA_ADMIN_USER` and `GRAFANA_ADMIN_PASSWORD`.

The worker includes the explicitly named `taskflow.noop` handler for pipeline smoke tests and
synthetic throughput measurement. Applications should register their actual handlers in a trusted
Python module exporting `register_tasks(registry)` and configure `TASKFLOW_TASKS_MODULE`; handler
names remain explicit allow-listed registry entries.

## Metrics and dashboard

Prometheus scrapes the public API scrape endpoint at `/metrics`, plus the internal `:9100/metrics`
endpoints on the worker, scheduler, outbox, and webhook processes. The authenticated dashboard
endpoint `/api/v1/metrics` remains available to API clients. Prometheus stores samples for 15 days;
Grafana provisions its Prometheus data source and the TaskFlow Overview dashboard from
`monitoring/`.

The instrumentation reports HTTP request counts and latency, job submissions and dispatch
throughput, worker attempt outcomes, execution duration, retries, terminal failures, active jobs,
worker liveness, background process readiness, outbox publications, and webhook attempt outcomes
and duration. No success, queue depth, or latency values are synthesized; series appear when the
corresponding operation has occurred.

## Load tests

These are real API-to-worker tests using the no-op handler. Each run submits the requested number
of jobs to the `default` queue with idempotency keys, waits for terminal states, and prints measured
submission/completion elapsed time, rates, and submission latency percentiles as JSON. Use a
separate tenant/API key for each run so tenant-scoped status totals represent only that run. The
tests do not claim to represent application handler CPU or network workload. For reruns, provision
a fresh tenant with an unused slug. No benchmark was run in the current environment because Docker
and Docker Compose are unavailable.

For a 10,000-job run, set `API_RATE_LIMIT_PER_MINUTE=20000` in `.env` before starting or recreating
the API service. Keep the requested count and command unchanged to compare runs:

```powershell
$env:TASKFLOW_API_KEY = docker compose exec -T api python -m taskflow.provision --tenant-slug load-100 --tenant-name "Load Test 100"
.venv\Scripts\python.exe scripts\load_test.py 100

$env:TASKFLOW_API_KEY = docker compose exec -T api python -m taskflow.provision --tenant-slug load-1000 --tenant-name "Load Test 1000"
.venv\Scripts\python.exe scripts\load_test.py 1000

$env:TASKFLOW_API_KEY = docker compose exec -T api python -m taskflow.provision --tenant-slug load-10000 --tenant-name "Load Test 10000"
.venv\Scripts\python.exe scripts\load_test.py 10000 --wait-timeout 1800
```

The script reports its unique queue name, accepted submission count, p50/p95 submission latency,
submission rate, terminal-state counts, and end-to-end completion rate. It exits nonzero if any
jobs fail or are cancelled, or if the wait timeout expires. A timeout report shows the observed
state counts; it does not label pending jobs as completed. Every run leaves its job records in
PostgreSQL for inspection.

## CI and local verification

GitHub Actions validates Compose, builds both container images, and runs Ruff, mypy, pytest, and a
backend wheel build on Python 3.12. A separate frontend job runs `npm ci`, TypeScript
type-checking, Vitest, and the production Vite build with Node 22. To run these checks locally:

```powershell
.venv\Scripts\ruff.exe check .
.venv\Scripts\mypy.exe src tests
.venv\Scripts\pytest.exe
cd frontend
npm ci
npm run typecheck
npm test
npm run build
```
