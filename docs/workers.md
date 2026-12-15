# Worker system

`taskflow.workers.Worker` is an async runtime intended to run in worker processes separate from
the API. Each process should construct its own Redis client, queue, allow-listed task registry,
and worker. Set `WORKER_CONCURRENCY` to control the number of concurrent handlers in each
process; run multiple processes when additional independent workers are needed.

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
point in each worker process. Handlers should load authoritative job state by `context.job_id`;
the stream payload is transport data, not a substitute for the durable job record. Handlers must
use `context.fencing_token` when writing to stateful downstream systems. Each worker ID is
generated uniquely unless an explicit ID is supplied.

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
its heartbeat. Lease renewal remains active while handlers run. A handler failure is logged and
its stream entry remains pending for later recovery; it is not acknowledged.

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
| `WORKER_RECOVERY_IDLE_SECONDS` | `30` | Minimum pending idle time before reclaim |
| `WORKER_RECOVERY_CHECK_INTERVAL_SECONDS` | `5` | How often to scan pending messages for reclaim |

Worker unit and concurrency behavior is tested with fakeredis. Live Redis integration remains a
deployment validation step.
