# Worker system

`taskflow.workers.Worker` is an async runtime intended to run in worker processes separate from
the API. Each process should construct its own Redis client, queue, allow-listed task registry,
and worker. Set `WORKER_CONCURRENCY` to control the number of concurrent handlers in each
process; run multiple processes when additional independent workers are needed.

The Compose worker starts through `python -m taskflow.service worker`, publishes internal
Prometheus health and execution metrics, and registers `taskflow.noop` for smoke/load testing.
Trusted application task modules may add handlers by exporting `register_tasks(registry)` and
setting `TASKFLOW_TASKS_MODULE`; they must not replace the explicit allow-list with dynamic task
imports.

## Registering safe task handlers

Handlers are registered by trusted application code. A queued payload selects a handler only by
its exact `task_type` key; it is never imported, evaluated, or treated as a module or command.

```python
import asyncio

from redis.asyncio import Redis

from taskflow.config import settings
from taskflow.queue import RedisStreamQueue
from taskflow.workers import TaskRegistry, Worker
from taskflow_app.tasks import send_notification


async def main() -> None:
    registry = TaskRegistry()
    registry.register("send_notification", send_notification)
    async with Redis.from_url(settings.redis_url, decode_responses=True) as redis:
        await Worker(RedisStreamQueue(redis), registry).run()


asyncio.run(main())
```

`send_notification` above is an application-defined async handler. Run the application entry
point in each worker process. The worker claims the durable job from PostgreSQL and dispatches its authoritative payload;
the stream payload is transport data, not a substitute for the job record. Handlers must use
`context.fencing_token` when writing to stateful downstream systems. Each worker ID is generated
uniquely unless an explicit ID is supplied.

## Leases, heartbeats, and shutdown

Workers publish expiring Redis heartbeats. `WorkerDirectory.live_worker_ids()` lists workers
whose heartbeats have not expired; a process crash is detected when Redis expires its key.
Pending queue messages are reclaimed after `WORKER_RECOVERY_IDLE_SECONDS`.

Before calling a handler, a worker atomically acquires a per-job execution lease. Lease
acquisition increments a persistent per-job fencing counter, and the resulting token is exposed
in `TaskContext`. Renewal and release compare both worker ID and token, so an expired owner
cannot renew or release a successor's lease. Handlers that perform writes must apply the token
at the write destination to reject delayed work from a stale lease holder.

`request_stop()` stops message intake and lets active handlers finish before the worker removes
its heartbeat. Lease renewal remains active while handlers run. Job claims and attempt outcomes
are persisted before acknowledging Redis messages. Duplicate messages for terminal jobs are
acknowledged without another handler invocation; messages for actively running or not-yet-
available jobs remain pending. Handler failures and timeouts are persisted through the Phase 6
retry manager: jobs are rescheduled with capped exponential backoff and jitter, and exhausted
jobs are routed to the dead-letter stream by the outbox publisher.

Handlers have a configurable execution timeout and stale durable claims are recoverable after
the stale-worker timeout. If PostgreSQL or Redis is unavailable, the worker leaves uncompleted
messages pending and retries Redis operations; active work whose Redis lease cannot be renewed
is left for stale recovery. Delivery and execution are at least once, not exactly once. Make
external side effects idempotent and enforce fencing tokens where supported.

## Configuration

The worker reads the following environment-backed settings:

| Environment variable | Default | Purpose |
| --- | ---: | --- |
| `WORKER_CONCURRENCY` | `4` | Concurrent handlers per worker process |
| `WORKER_POLL_INTERVAL_SECONDS` | `0.1` | Delay when no queue message is available |
| `WORKER_HEARTBEAT_INTERVAL_SECONDS` | `5` | Worker heartbeat refresh period |
| `WORKER_HEARTBEAT_TTL_SECONDS` | `15` | Worker heartbeat expiration time |
| `WORKER_EXECUTION_LEASE_SECONDS` | `30` | Execution lease duration |
| `WORKER_LEASE_RENEW_INTERVAL_SECONDS` | `10` | Lease renewal period |
| `WORKER_EXECUTION_TIMEOUT_SECONDS` | `60` | Maximum handler execution duration |
| `WORKER_STALE_AFTER_SECONDS` | `120` | Time before another worker can reclaim a stale job |
| `WORKER_RECOVERY_IDLE_SECONDS` | `30` | Minimum pending idle time before reclaim |
| `WORKER_RECOVERY_CHECK_INTERVAL_SECONDS` | `5` | How often to scan pending messages for reclaim |
| `SCHEDULER_POLL_INTERVAL_SECONDS` | `1` | Scheduler due-work poll interval |
| `SCHEDULER_RECOVERY_INTERVAL_SECONDS` | `30` | Period for rebuilding Redis ZSET indexes from PostgreSQL |
| `SCHEDULER_LEASE_SECONDS` | `30` | Scheduler coordination lease duration |
| `SCHEDULER_BATCH_SIZE` | `100` | Maximum due items per scheduler cycle |
| `RETRY_MAX_ATTEMPTS` | `3` | Total executions, including the initial attempt |
| `RETRY_BASE_DELAY_SECONDS` | `1` | Exponential retry delay base |
| `RETRY_MAX_DELAY_SECONDS` | `300` | Retry delay cap |
| `RETRY_JITTER_RATIO` | `0.2` | Multiplicative jitter fraction, from `0` to `1` |

Worker, duplicate delivery, timeout, stale recovery, and injected outage behavior is tested with
fakeredis and a durable-store test double. Live PostgreSQL and Redis integration remains a
deployment validation step. See [reliability.md](reliability.md) for outbox operation and the
at-least-once guarantee.
