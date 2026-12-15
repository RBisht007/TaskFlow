from collections import Counter
from collections.abc import AsyncIterator

import fakeredis.aioredis
import pytest

from taskflow.queue import Priority, RedisStreamQueue


@pytest.fixture
async def redis_client() -> AsyncIterator[fakeredis.aioredis.FakeRedis]:
    client = fakeredis.aioredis.FakeRedis(decode_responses=True)
    yield client
    await client.aclose()


@pytest.fixture
def priority_weights() -> dict[Priority, int]:
    return {
        Priority.CRITICAL: 2,
        Priority.HIGH: 1,
        Priority.NORMAL: 1,
        Priority.LOW: 1,
    }


@pytest.mark.asyncio
async def test_enqueue_read_and_acknowledge(redis_client: fakeredis.aioredis.FakeRedis) -> None:
    queue = RedisStreamQueue(redis_client)
    message_id = await queue.enqueue("job-1", {"task": "email"}, Priority.HIGH)

    message = await queue.read_next("worker-1")

    assert message is not None
    assert message.message_id == message_id
    assert message.job_id == "job-1"
    assert message.payload == {"task": "email"}
    assert message.priority is Priority.HIGH
    assert await queue.acknowledge(message)
    assert not await queue.acknowledge(message)
    assert await queue.pending(Priority.HIGH) == []


@pytest.mark.asyncio
async def test_acknowledgement_does_not_remove_entry_from_another_consumer_group(
    redis_client: fakeredis.aioredis.FakeRedis,
) -> None:
    first_group = RedisStreamQueue(redis_client, consumer_group="workers-a")
    second_group = RedisStreamQueue(redis_client, consumer_group="workers-b")
    await first_group.enqueue("job-shared", {"value": 1}, Priority.HIGH)
    first_message = await first_group.read_next("worker-a")

    assert first_message is not None
    assert await first_group.acknowledge(first_message)
    second_message = await second_group.read_next("worker-b")

    assert second_message is not None
    assert second_message.job_id == "job-shared"


@pytest.mark.asyncio
async def test_priority_streams_follow_configured_weighted_fairness(
    redis_client: fakeredis.aioredis.FakeRedis,
    priority_weights: dict[Priority, int],
) -> None:
    queue = RedisStreamQueue(redis_client, priority_weights=priority_weights)
    for priority in Priority:
        for index in range(5):
            await queue.enqueue(f"{priority.value}-{index}", {}, priority)

    received = [
        await queue.read_next("worker-1")
        for _ in range(sum(priority_weights.values()))
    ]

    assert all(message is not None for message in received)
    assert Counter(message.priority for message in received if message is not None) == Counter(
        priority_weights
    )


@pytest.mark.asyncio
async def test_pending_messages_track_consumer_idle_time_and_delivery_count(
    redis_client: fakeredis.aioredis.FakeRedis,
) -> None:
    queue = RedisStreamQueue(redis_client)
    await queue.enqueue("job-pending", {"value": 1}, Priority.NORMAL)

    message = await queue.read_next("worker-1")
    pending = await queue.pending(Priority.NORMAL)

    assert message is not None
    assert len(pending) == 1
    assert pending[0].message_id == message.message_id
    assert pending[0].consumer == "worker-1"
    assert pending[0].idle_ms >= 0
    assert pending[0].delivery_count == 1


@pytest.mark.asyncio
async def test_abandoned_messages_are_recovered_by_another_consumer(
    redis_client: fakeredis.aioredis.FakeRedis,
) -> None:
    queue = RedisStreamQueue(redis_client)
    await queue.enqueue("job-abandoned", {"value": 2}, Priority.CRITICAL)
    original = await queue.read_next("worker-1")

    assert original is not None
    recovered = await queue.recover_abandoned("worker-2", min_idle_ms=0)

    assert len(recovered) == 1
    assert recovered[0].message_id == original.message_id
    assert recovered[0].job_id == "job-abandoned"
    pending = await queue.pending(Priority.CRITICAL)
    assert pending[0].consumer == "worker-2"
    assert pending[0].delivery_count == 2


@pytest.mark.asyncio
async def test_recovery_count_limits_total_messages_across_priority_streams(
    redis_client: fakeredis.aioredis.FakeRedis,
) -> None:
    queue = RedisStreamQueue(redis_client)
    for priority in Priority:
        await queue.enqueue(f"job-{priority.value}", {}, priority)
        assert await queue.read_next("worker-1") is not None

    recovered = await queue.recover_abandoned("worker-2", min_idle_ms=0, count=1)

    assert len(recovered) == 1
    assert recovered[0].priority is Priority.CRITICAL


@pytest.mark.asyncio
async def test_group_creation_is_idempotent_and_existing_stream_entries_are_consumed(
    redis_client: fakeredis.aioredis.FakeRedis,
) -> None:
    queue = RedisStreamQueue(redis_client)
    await queue.enqueue("job-before-group", {"value": 3})

    await queue.ensure_group()
    await queue.ensure_group()
    message = await queue.read_next("worker-1")

    assert message is not None
    assert message.job_id == "job-before-group"


@pytest.mark.asyncio
async def test_invalid_priority_weights_are_rejected(
    redis_client: fakeredis.aioredis.FakeRedis,
) -> None:
    with pytest.raises(ValueError, match="priority_weights"):
        RedisStreamQueue(
            redis_client,
            priority_weights={
                Priority.CRITICAL: 1,
                Priority.HIGH: 0,
                Priority.NORMAL: 1,
                Priority.LOW: 1,
            },
        )
