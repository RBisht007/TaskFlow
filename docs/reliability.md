# Reliability and fault tolerance

Phase 5 adds durable worker execution state and a PostgreSQL-to-Redis outbox publisher.
Apply Alembic revision `0002_reliability` before starting workers or the publisher.

## Transactional outbox publisher

Create each queued `Job` and its `OutboxEvent` with event type `job.queued` in the same
PostgreSQL transaction. The event's `aggregate_id` is the job UUID and its payload is the
handler payload (including a registered `task_type`). An optional `priority` field accepts
`critical`, `high`, `normal`, or `low`; it defaults to `normal`.

Run one or more publisher processes with a shared Redis queue. Publishers claim available
rows using `FOR UPDATE SKIP LOCKED`, commit the claim, append to Redis Streams, then mark the
event published. Redis failures return the event to `pending` with a retry delay. A publisher
crash leaves an expiring `publishing` claim for another publisher to reclaim.

```python
import asyncio

from redis.asyncio import Redis

from taskflow.config import settings
from taskflow.db.session import SessionFactory
from taskflow.outbox import OutboxPublisher
from taskflow.queue import RedisStreamQueue


async def main() -> None:
    async with Redis.from_url(settings.redis_url, decode_responses=True) as redis:
        queue = RedisStreamQueue(redis)
        await OutboxPublisher(SessionFactory, queue).run(asyncio.Event())


asyncio.run(main())
```

If Redis accepts a publish but PostgreSQL does not record `published`, the event can be
published again after its claim expires. Duplicate Redis messages are expected; workers use
the durable job row to avoid concurrent or repeat execution after a terminal state. Delivery
and execution are **at least once**, not exactly once.

Unsupported event types or invalid priorities are moved to `failed` and recorded in
`last_error`; they need operator intervention. Redis/DB transient errors are logged and
retried; persistent failures should be alerted on operationally.

## Durable worker execution

Workers claim available queued jobs in a PostgreSQL transaction, create a `JobAttempt`, and
update the job to `running` with an owner and timestamp. The handler payload is loaded from
PostgreSQL, not trusted from the Redis message. Success stores the terminal job and attempt
state before acknowledging the Redis message. Handler failures and timeouts use the Phase 6
retry manager: attempts are persisted as failed, then the job is either returned to `queued`
with a future `available_at`, or marked failed with a transactional dead-letter outbox event.

The retry policy defaults to three total attempts, capped exponential backoff, and jitter.
Exhausted jobs are sent to `taskflow:{queue}:dead-letter` by the outbox publisher. See
[scheduler.md](scheduler.md) for policy configuration and scheduler operation.

Duplicate messages for succeeded, failed, cancelled, or missing jobs are acknowledged without
calling a handler. If a durable job is already running, a duplicate remains pending; if the
worker owning it disappears, another worker can claim it after the stale-worker timeout.
Stale attempts are marked failed before a replacement attempt is created.

The default execution timeout is 60 seconds and the default stale-worker timeout is 120
seconds. The stale timeout must exceed the execution timeout. A timed-out handler is cancelled
and its job/attempt follow the retry policy; after exhaustion the job is marked failed and
routed to the dead-letter stream. Cancellation cannot undo an external side effect that
already happened.

PostgreSQL errors during claim/completion leave the Redis message unacknowledged. Redis read
and claim errors are retried by the worker loop. If Redis becomes unavailable during active
execution, lease renewal fails and the worker leaves the job running and the message pending;
stale recovery can reclaim it after service recovery. Completion persisted before an ack
outage is safe to redeliver because the terminal DB state causes the duplicate to be skipped.

Handlers must make external side effects idempotent and should enforce
`TaskContext.fencing_token` at stateful destinations. The database and Redis leases prevent
ordinary concurrent duplicate execution, but crashes across external side-effect and database
commit boundaries can cause re-execution. Do not treat this design as exactly-once processing.

## Verification scope

Tests exercise durable state transitions with a database-session test double, and Redis
publishing, duplicate delivery, timeouts, worker recovery, and Redis/PostgreSQL failure paths
with fakeredis and injected failures. They do not replace integration validation against live
PostgreSQL and Redis; those services were unavailable during local Phase 5 verification.
