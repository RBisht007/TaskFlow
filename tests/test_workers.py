import asyncio
from collections.abc import AsyncIterator
from typing import Any

import fakeredis.aioredis
import pytest

from taskflow.queue import Priority, RedisStreamQueue
from taskflow.workers import (
    ExecutionLeaseManager,
    TaskContext,
    TaskRegistry,
    UnknownTaskType,
    Worker,
    WorkerConfig,
    WorkerDirectory,
)


@pytest.fixture
async def redis_client() -> AsyncIterator[fakeredis.aioredis.FakeRedis]:
    client = fakeredis.aioredis.FakeRedis(decode_responses=True)
    yield client
    await client.aclose()


def fast_worker_config(concurrency: int = 1) -> WorkerConfig:
    return WorkerConfig(
        concurrency=concurrency,
        poll_interval_seconds=0.005,
        heartbeat_interval_seconds=0.01,
        heartbeat_ttl_seconds=0.05,
        execution_lease_seconds=0.1,
        lease_renew_interval_seconds=0.02,
        recovery_idle_seconds=0.05,
        recovery_check_interval_seconds=0.005,
    )


@pytest.mark.asyncio
async def test_concurrent_lease_acquisition_has_one_owner_and_fences_stale_owner(
    redis_client: fakeredis.aioredis.FakeRedis,
) -> None:
    leases = ExecutionLeaseManager(redis_client)

    acquired = await asyncio.gather(
        *(
            leases.acquire("job-shared", f"worker-{index}", ttl_ms=30)
            for index in range(12)
        )
    )

    owners = [lease for lease in acquired if lease is not None]
    assert len(owners) == 1
    first = owners[0]

    await asyncio.sleep(0.04)
    second = await leases.acquire("job-shared", "worker-next", ttl_ms=100)

    assert second is not None
    assert second.fencing_token > first.fencing_token
    assert not await leases.renew(first, ttl_ms=100)
    assert not await leases.release(first)
    assert await leases.renew(second, ttl_ms=100)
    assert await leases.release(second)


@pytest.mark.asyncio
async def test_worker_executes_with_bounded_concurrency_and_drains_on_shutdown(
    redis_client: fakeredis.aioredis.FakeRedis,
) -> None:
    queue = RedisStreamQueue(redis_client)
    registry = TaskRegistry()
    started = asyncio.Event()
    release_handlers = asyncio.Event()
    running = 0
    max_running = 0
    completed: list[str] = []
    contexts: list[TaskContext] = []

    async def blocked_handler(context: TaskContext, payload: dict[str, Any]) -> None:
        nonlocal running, max_running
        running += 1
        max_running = max(max_running, running)
        contexts.append(context)
        if running == 3:
            started.set()
        await release_handlers.wait()
        completed.append(context.job_id)
        running -= 1

    registry.register("block", blocked_handler)
    for index in range(5):
        await queue.enqueue(f"job-{index}", {"task_type": "block"}, Priority.NORMAL)

    worker = Worker(queue, registry, fast_worker_config(concurrency=3))
    run_task = asyncio.create_task(worker.run())
    await asyncio.wait_for(started.wait(), timeout=1)
    await asyncio.sleep(0.06)
    assert await WorkerDirectory(redis_client).is_alive(worker.worker_id)
    worker.request_stop()
    release_handlers.set()
    await asyncio.wait_for(run_task, timeout=1)

    assert max_running == 3
    assert len(completed) == 3
    assert all(context.worker_id == worker.worker_id for context in contexts)
    assert all(context.fencing_token > 0 for context in contexts)
    assert not await WorkerDirectory(redis_client).is_alive(worker.worker_id)
    assert await queue.pending(Priority.NORMAL) == []


@pytest.mark.asyncio
async def test_worker_renews_execution_lease_for_long_running_handler(
    redis_client: fakeredis.aioredis.FakeRedis,
) -> None:
    queue = RedisStreamQueue(redis_client)
    registry = TaskRegistry()
    seen_tokens: list[int] = []
    started = asyncio.Event()

    async def slow_handler(context: TaskContext, payload: dict[str, Any]) -> None:
        seen_tokens.append(context.fencing_token)
        started.set()
        await asyncio.sleep(0.08)

    registry.register("slow", slow_handler)
    await queue.enqueue("long-job", {"task_type": "slow"})
    worker = Worker(queue, registry, fast_worker_config())
    run_task = asyncio.create_task(worker.run())

    await asyncio.wait_for(started.wait(), timeout=1)
    worker.request_stop()
    await asyncio.wait_for(run_task, timeout=1)

    assert len(seen_tokens) == 1
    assert await queue.pending(Priority.NORMAL) == []


@pytest.mark.asyncio
async def test_worker_directory_expires_crashed_worker_heartbeats(
    redis_client: fakeredis.aioredis.FakeRedis,
) -> None:
    directory = WorkerDirectory(redis_client)

    await directory.heartbeat("crashed-worker", ttl_ms=10)

    assert await directory.is_alive("crashed-worker")
    assert await directory.live_worker_ids() == {"crashed-worker"}
    await asyncio.sleep(0.03)
    assert not await directory.is_alive("crashed-worker")
    assert await directory.live_worker_ids() == set()


@pytest.mark.asyncio
async def test_worker_recovers_abandoned_message_while_queue_remains_busy(
    redis_client: fakeredis.aioredis.FakeRedis,
) -> None:
    queue = RedisStreamQueue(redis_client)
    registry = TaskRegistry()
    stale_job_started = asyncio.Event()

    async def handler(context: TaskContext, payload: dict[str, Any]) -> None:
        if context.job_id == "stale-job":
            stale_job_started.set()
        else:
            await asyncio.sleep(0.02)

    registry.register("work", handler)
    await queue.enqueue("stale-job", {"task_type": "work"})
    assert await queue.read_next("crashed-worker:0") is not None
    for index in range(10):
        await queue.enqueue(f"busy-{index}", {"task_type": "work"})
    await asyncio.sleep(0.02)

    config = WorkerConfig(
        concurrency=1,
        poll_interval_seconds=0.002,
        heartbeat_interval_seconds=0.01,
        heartbeat_ttl_seconds=0.05,
        execution_lease_seconds=0.1,
        lease_renew_interval_seconds=0.02,
        recovery_idle_seconds=0.01,
        recovery_check_interval_seconds=0.005,
    )
    worker = Worker(queue, registry, config)
    run_task = asyncio.create_task(worker.run())
    await asyncio.wait_for(stale_job_started.wait(), timeout=1)
    worker.request_stop()
    await asyncio.wait_for(run_task, timeout=1)


def test_task_registry_resolves_only_explicitly_registered_names() -> None:
    registry = TaskRegistry()

    with pytest.raises(UnknownTaskType, match="not registered"):
        registry.resolve("os.system")
