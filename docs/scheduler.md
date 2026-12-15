# Scheduler and retries

Apply Alembic revision `0003_scheduled_dispatch` before starting Phase 6 workers or
schedulers:

```powershell
alembic upgrade head
```

PostgreSQL remains the source of truth. Redis Sorted Sets index queued job availability and
recurring schedule next-run times; the scheduler rebuilds those indexes from PostgreSQL after
Redis data loss. The `jobs.dispatched_at` marker prevents recovery scans from repeatedly
re-enqueueing work already published. A Redis lease coordinates scheduler instances, and
recurring schedule rows are advanced under a PostgreSQL row lock. Delivery remains at least
once, so duplicate stream messages are handled by durable worker claims.

## Delayed jobs

Create and commit the queued job before indexing it. `run_at` must include a timezone; it is
normalized to UTC in PostgreSQL and represented as a Unix timestamp in the queue's ZSET.

```python
from datetime import datetime
from uuid import UUID

from taskflow.scheduler import TaskScheduler

scheduler = TaskScheduler(redis, queue, SessionFactory)
await scheduler.schedule_job(
    UUID("00000000-0000-0000-0000-000000000001"),
    datetime.fromisoformat("2026-12-17T09:00:00+05:30"),
)
await scheduler.cancel_job(job_id)
```

Cancellation changes only queued jobs to `cancelled`; a running job cannot be cancelled by this
operation. The scheduler removes cancelled jobs from its index. If a Redis write fails after the
database transaction, the next reconciliation restores the ZSET entry.

## Recurring schedules

Schedules use five-field cron expressions and IANA timezone names. `start_at` is an optional,
timezone-aware anchor; the first occurrence is the first cron time strictly after that anchor.
Each due occurrence creates a durable `Job` and `job.queued` outbox event in the same database
transaction that advances `next_run_at`.

```python
schedule_id = await scheduler.create_schedule(
    tenant_id,
    "morning-report",
    "30 9 * * 1-5",
    "America/Los_Angeles",
    {"task_type": "send_report"},
)
await scheduler.cancel_schedule(schedule_id)
```

Cron evaluation uses the schedule's timezone-aware local time, including daylight-saving
transitions; persisted occurrence times are UTC. A schedule can be cancelled by setting
`enabled = false` through the scheduler. Duplicate occurrence creation is prevented by the
PostgreSQL row lock and atomic schedule/job/outbox transaction.

## Operation and recovery

Workers using the default durable job store run a coordinated scheduler loop alongside message
consumption. A standalone scheduler process can also call `TaskScheduler.run(stop_event)`.
Multiple instances share the queue-specific Redis lease; lease ownership is checked on renew and
release. The default ZSET recovery interval is 30 seconds, poll interval is 1 second, and due
dispatch batches are limited to 100. Scheduler Redis, PostgreSQL, and lease failures are logged;
the loop retries on its next poll.

## Retries and dead letters

The default `RetryPolicy` allows three total attempts, with one-second exponential base delay,
a 300-second cap, and 20% multiplicative jitter. The attempt that just failed is included in
the backoff calculation. The job and attempt transition is committed before the failed queue
message is acknowledged. A retry returns the job to `queued`, clears its durable dispatch
marker, and adds its next availability to the scheduler ZSET. Exhausted jobs become `failed`
and create a transactional `job.dead_letter` outbox event; the outbox publisher routes it to
`taskflow:{queue}:dead-letter`.

`RetryPolicy` and scheduler timings can be overridden with the `RETRY_*` and `SCHEDULER_*`
environment variables. `max_attempts` counts the initial execution. Applications supplying a
custom worker job store should also supply a compatible `RetryManager` if they want automatic
retry handling.
