import asyncio
from collections.abc import AsyncIterator
from typing import Any
from uuid import UUID, uuid4

import fakeredis.aioredis
import pytest
from prometheus_client import REGISTRY

from taskflow.queue import Priority, QueueMessage, RedisStreamQueue
from taskflow.workers import (
    ExecutionLeaseManager,
    JobClaim,
    JobExecution,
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


class InMemoryJobStore:
    def __init__(self, task_type: str, job_ids: list[str] | None = None) -> None:
        self.payloads = {job_id: {"task_type": task_type} for job_id in (job_ids or [])}
        self.statuses = {job_id: "queued" for job_id in self.payloads}
        self.executions: dict[str, JobExecution] = {}

    async def claim(self, job_id: str, queue_name: str, worker_id: str) -> JobClaim:
        try:
            UUID(job_id)
        except ValueError:
            return JobClaim(None, True)
        status = self.statuses.get(job_id)
        if status is None or status in {"succeeded", "failed"}:
            return JobClaim(None, True)
        if status == "running":
            return JobClaim(None, False)
        execution = JobExecution(UUID(job_id), uuid4(), self.payloads[job_id])
        self.executions[job_id] = execution
        self.statuses[job_id] = "running"
        return JobClaim(execution, False)

    async def succeed(self, execution: JobExecution, worker_id: str) -> bool:
        job_id = str(execution.job_id)
        if self.statuses.get(job_id) != "running":
            return False
        self.statuses[job_id] = "succeeded"
        return True

    async def fail(self, execution: JobExecution, worker_id: str, error: str) -> bool:
        job_id = str(execution.job_id)
        if self.statuses.get(job_id) != "running":
            return False
        self.statuses[job_id] = "failed"
        return True


@pytest.mark.asyncio
async def test_concurrent_lease_acquisition_has_one_owner_and_fences_stale_owner(
    redis_client: fakeredis.aioredis.FakeRedis,
) -> None:
    leases = ExecutionLeaseManager(redis_client)

    acquired = await asyncio.gather(
        *(leases.acquire("job-shared", f"worker-{index}", ttl_ms=30) for index in range(12))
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
    job_ids = [str(uuid4()) for _ in range(5)]
    for index in range(5):
        await queue.enqueue(job_ids[index], {"task_type": "block"}, Priority.NORMAL)

    store = InMemoryJobStore("block", job_ids)
    worker = Worker(queue, registry, fast_worker_config(concurrency=3), job_store=store)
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
    job_id = str(uuid4())
    await queue.enqueue(job_id, {"task_type": "slow"})
    worker = Worker(
        queue,
        registry,
        fast_worker_config(),
        job_store=InMemoryJobStore("slow", [job_id]),
    )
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
    stale_job_id = str(uuid4())
    stale_job_executions = 0

    async def handler(context: TaskContext, payload: dict[str, Any]) -> None:
        nonlocal stale_job_executions
        if context.job_id == stale_job_id:
            stale_job_executions += 1
            stale_job_started.set()
        else:
            await asyncio.sleep(0.02)

    registry.register("work", handler)
    job_ids = [stale_job_id, *(str(uuid4()) for _ in range(10))]
    await queue.enqueue(stale_job_id, {"task_type": "work"})
    assert await queue.read_next("crashed-worker:0") is not None
    for job_id in job_ids[1:]:
        await queue.enqueue(job_id, {"task_type": "work"})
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
    worker = Worker(queue, registry, config, job_store=InMemoryJobStore("work", job_ids))
    run_task = asyncio.create_task(worker.run())
    await asyncio.wait_for(stale_job_started.wait(), timeout=1)
    worker.request_stop()
    await asyncio.wait_for(run_task, timeout=1)

    assert stale_job_executions == 1
    assert await queue.pending(Priority.NORMAL) == []


@pytest.mark.asyncio
async def test_duplicate_messages_do_not_execute_a_durable_job_concurrently(
    redis_client: fakeredis.aioredis.FakeRedis,
) -> None:
    completed_before = REGISTRY.get_sample_value("taskflow_jobs_completed_total") or 0
    queue = RedisStreamQueue(redis_client)
    registry = TaskRegistry()
    job_id = str(uuid4())
    started = asyncio.Event()
    release = asyncio.Event()
    executions = 0

    async def handler(context: TaskContext, payload: dict[str, Any]) -> None:
        nonlocal executions
        executions += 1
        started.set()
        await release.wait()

    registry.register("work", handler)
    await queue.enqueue(job_id, {"task_type": "work"})
    await queue.enqueue(job_id, {"task_type": "work"})
    store = InMemoryJobStore("work", [job_id])
    worker = Worker(queue, registry, fast_worker_config(concurrency=2), job_store=store)
    run_task = asyncio.create_task(worker.run())

    await asyncio.wait_for(started.wait(), timeout=1)
    release.set()
    for _ in range(100):
        if await queue.pending(Priority.NORMAL) == []:
            break
        await asyncio.sleep(0.01)
    worker.request_stop()
    await asyncio.wait_for(run_task, timeout=1)

    assert executions == 1
    assert store.statuses[job_id] == "succeeded"
    assert REGISTRY.get_sample_value("taskflow_jobs_completed_total") == completed_before + 1
    assert await queue.pending(Priority.NORMAL) == []


@pytest.mark.asyncio
async def test_worker_times_out_handler_and_persists_terminal_failure(
    redis_client: fakeredis.aioredis.FakeRedis,
) -> None:
    queue = RedisStreamQueue(redis_client)
    registry = TaskRegistry()
    job_id = str(uuid4())
    started = asyncio.Event()

    async def hanging_handler(context: TaskContext, payload: dict[str, Any]) -> None:
        started.set()
        await asyncio.sleep(1)

    registry.register("hang", hanging_handler)
    await queue.enqueue(job_id, {"task_type": "hang"})
    store = InMemoryJobStore("hang", [job_id])
    config = WorkerConfig(
        concurrency=1,
        poll_interval_seconds=0.005,
        heartbeat_interval_seconds=0.01,
        heartbeat_ttl_seconds=0.05,
        execution_lease_seconds=0.1,
        lease_renew_interval_seconds=0.02,
        execution_timeout_seconds=0.03,
        stale_worker_timeout_seconds=0.1,
        recovery_idle_seconds=0.01,
        recovery_check_interval_seconds=0.005,
    )
    worker = Worker(queue, registry, config, job_store=store)
    run_task = asyncio.create_task(worker.run())

    await asyncio.wait_for(started.wait(), timeout=1)
    for _ in range(100):
        if store.statuses[job_id] == "failed":
            break
        await asyncio.sleep(0.01)
    worker.request_stop()
    await asyncio.wait_for(run_task, timeout=1)

    assert store.statuses[job_id] == "failed"
    assert await queue.pending(Priority.NORMAL) == []


@pytest.mark.asyncio
async def test_worker_recovers_after_postgres_claim_outage(
    redis_client: fakeredis.aioredis.FakeRedis,
) -> None:
    queue = RedisStreamQueue(redis_client)
    registry = TaskRegistry()
    job_id = str(uuid4())
    completed = asyncio.Event()

    async def handler(context: TaskContext, payload: dict[str, Any]) -> None:
        completed.set()

    class FlakyJobStore(InMemoryJobStore):
        failed_once = False

        async def claim(self, job_id: str, queue_name: str, worker_id: str) -> JobClaim:
            if not self.failed_once:
                self.failed_once = True
                raise ConnectionError("PostgreSQL unavailable")
            return await super().claim(job_id, queue_name, worker_id)

    registry.register("work", handler)
    await queue.enqueue(job_id, {"task_type": "work"})
    store = FlakyJobStore("work", [job_id])
    worker = Worker(queue, registry, fast_worker_config(), job_store=store)
    run_task = asyncio.create_task(worker.run())

    await asyncio.wait_for(completed.wait(), timeout=1)
    worker.request_stop()
    await asyncio.wait_for(run_task, timeout=1)

    assert store.failed_once
    assert store.statuses[job_id] == "succeeded"
    assert await queue.pending(Priority.NORMAL) == []


@pytest.mark.asyncio
async def test_worker_recovers_after_redis_read_outage(
    redis_client: fakeredis.aioredis.FakeRedis,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    queue = RedisStreamQueue(redis_client)
    registry = TaskRegistry()
    job_id = str(uuid4())
    completed = asyncio.Event()
    reads = 0
    original_read = queue.read_next

    async def handler(context: TaskContext, payload: dict[str, Any]) -> None:
        completed.set()

    async def flaky_read(consumer_name: str) -> QueueMessage | None:
        nonlocal reads
        reads += 1
        if reads == 1:
            raise ConnectionError("Redis unavailable")
        return await original_read(consumer_name)

    registry.register("work", handler)
    await queue.enqueue(job_id, {"task_type": "work"})
    monkeypatch.setattr(queue, "read_next", flaky_read)
    store = InMemoryJobStore("work", [job_id])
    worker = Worker(queue, registry, fast_worker_config(), job_store=store)
    run_task = asyncio.create_task(worker.run())

    await asyncio.wait_for(completed.wait(), timeout=1)
    worker.request_stop()
    await asyncio.wait_for(run_task, timeout=1)

    assert reads >= 2
    assert store.statuses[job_id] == "succeeded"
    assert await queue.pending(Priority.NORMAL) == []


def test_task_registry_resolves_only_explicitly_registered_names() -> None:
    registry = TaskRegistry()

    with pytest.raises(UnknownTaskType, match="not registered"):
        registry.resolve("os.system")
