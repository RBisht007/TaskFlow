# Redis Streams queue

`taskflow.queue.RedisStreamQueue` is an async queue transport over Redis Streams. It expects a
`redis.asyncio.Redis` client and does not create or close that client; the application owns its
lifecycle.

## Usage

```python
import asyncio

from redis.asyncio import Redis

from taskflow.queue import Priority, RedisStreamQueue


async def main() -> None:
    async with Redis.from_url("redis://localhost:6379/0", decode_responses=True) as redis:
        queue = RedisStreamQueue(redis, queue_name="default")
        await queue.enqueue("job-123", {"kind": "send_email"}, Priority.HIGH)
        message = await queue.read_next("worker-1")
        if message is not None:
            # Process the durable job represented by message.job_id.
            await queue.acknowledge(message)


asyncio.run(main())
```

The caller should load the authoritative job from PostgreSQL using `job_id`; the stream payload
is a serialized transport payload, not a replacement for durable job state.

## Streams and priority fairness

Each named queue has separate `critical`, `high`, `normal`, and `low` streams. `ensure_group()`
creates the configured consumer group across those streams, starting at stream ID `0` so
messages enqueued before group creation remain consumable. `read_next()` ensures the group exists
and reads one message non-blockingly.

The default weighted schedule is critical:8, high:4, normal:2, low:1. The schedule advances
between reads, so a continuously busy higher-priority stream receives more service without
indefinitely starving lower-priority streams. Pass a positive weight for every `Priority` to
customize the ratio.

## Delivery state and recovery

Unacknowledged deliveries remain in the consumer group's pending-entry list. `pending(priority)`
reports their consumer, idle time, and delivery count. `acknowledge(message)` atomically
acknowledges the delivery with a Lua script; acknowledging an already-acked message returns
`False`. Acknowledgement intentionally leaves the stream entry in place so other consumer
groups can still read it; stream retention and trimming should be managed separately.

`recover_abandoned(consumer_name, min_idle_ms, count)` uses Redis `XAUTOCLAIM` (Redis 6.2+)
to transfer stale pending messages to another consumer. Redis performs this claim atomically
and increments the delivery count. `count` limits the total number recovered across all
priority streams. Recovered messages must be processed idempotently because a consumer may have
completed work but failed before acknowledging it.

Enqueue uses a Lua script to append each job message atomically. Queue messages are not deduped;
the job ID and database idempotency mechanisms remain responsible for duplicate work safety.

## Testing

Queue unit and integration behavior is exercised against fakeredis, including Lua execution,
consumer groups, acknowledgements, priority fairness, pending state, and abandoned-message
recovery. A live Redis deployment should also be exercised in infrastructure-enabled CI or
before production rollout.
