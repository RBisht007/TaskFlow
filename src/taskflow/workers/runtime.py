"""Async worker runtime for independently launched TaskFlow worker processes."""

import asyncio
import logging
import time
from dataclasses import dataclass
from uuid import uuid4

from redis.asyncio import Redis

from taskflow.config import settings
from taskflow.queue import QueueMessage, RedisStreamQueue
from taskflow.workers.leases import ExecutionLease, ExecutionLeaseManager
from taskflow.workers.registry import TaskContext, TaskHandler, TaskRegistry

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class WorkerConfig:
    concurrency: int = 4
    poll_interval_seconds: float = 0.1
    heartbeat_interval_seconds: float = 5
    heartbeat_ttl_seconds: float = 15
    execution_lease_seconds: float = 30
    lease_renew_interval_seconds: float = 10
    recovery_idle_seconds: float = 30
    recovery_check_interval_seconds: float = 5

    def __post_init__(self) -> None:
        if self.concurrency < 1:
            raise ValueError("concurrency must be positive")
        durations = (
            self.poll_interval_seconds,
            self.heartbeat_interval_seconds,
            self.heartbeat_ttl_seconds,
            self.execution_lease_seconds,
            self.lease_renew_interval_seconds,
            self.recovery_check_interval_seconds,
        )
        if any(duration <= 0 for duration in durations):
            raise ValueError("worker durations must be positive")
        if self.recovery_idle_seconds < 0:
            raise ValueError("recovery idle duration must not be negative")
        if self.heartbeat_interval_seconds >= self.heartbeat_ttl_seconds:
            raise ValueError("heartbeat interval must be less than heartbeat TTL")
        if self.lease_renew_interval_seconds >= self.execution_lease_seconds:
            raise ValueError("lease renewal interval must be less than execution lease TTL")
        if self.heartbeat_ttl_seconds < 0.001 or self.execution_lease_seconds < 0.001:
            raise ValueError("heartbeat and execution lease TTLs must be at least one millisecond")

    @classmethod
    def from_settings(cls) -> "WorkerConfig":
        return cls(
            concurrency=settings.worker_concurrency,
            poll_interval_seconds=settings.worker_poll_interval_seconds,
            heartbeat_interval_seconds=settings.worker_heartbeat_interval_seconds,
            heartbeat_ttl_seconds=settings.worker_heartbeat_ttl_seconds,
            execution_lease_seconds=settings.worker_execution_lease_seconds,
            lease_renew_interval_seconds=settings.worker_lease_renew_interval_seconds,
            recovery_idle_seconds=settings.worker_recovery_idle_seconds,
            recovery_check_interval_seconds=settings.worker_recovery_check_interval_seconds,
        )

    @property
    def execution_lease_ttl_ms(self) -> int:
        return int(self.execution_lease_seconds * 1000)

    @property
    def recovery_idle_ms(self) -> int:
        return int(self.recovery_idle_seconds * 1000)

    @property
    def heartbeat_ttl_ms(self) -> int:
        return int(self.heartbeat_ttl_seconds * 1000)


class WorkerDirectory:
    def __init__(self, redis: Redis, namespace: str = "taskflow:workers") -> None:
        self.redis = redis
        self.namespace = namespace.rstrip(":")

    def _key(self, worker_id: str) -> str:
        if not worker_id:
            raise ValueError("worker_id must not be empty")
        return f"{self.namespace}:{worker_id}:heartbeat"

    async def heartbeat(self, worker_id: str, ttl_ms: int) -> None:
        if ttl_ms < 1:
            raise ValueError("ttl_ms must be positive")
        await self.redis.set(self._key(worker_id), str(time.time_ns()), px=ttl_ms)

    async def is_alive(self, worker_id: str) -> bool:
        return bool(await self.redis.exists(self._key(worker_id)))

    async def live_worker_ids(self) -> set[str]:
        prefix = f"{self.namespace}:"
        worker_ids: set[str] = set()
        async for key in self.redis.scan_iter(match=f"{prefix}*:heartbeat"):
            key_text = str(key)
            if key_text.startswith(prefix) and key_text.endswith(":heartbeat"):
                worker_ids.add(key_text[len(prefix) : -len(":heartbeat")])
        return worker_ids

    async def unregister(self, worker_id: str) -> None:
        await self.redis.delete(self._key(worker_id))


class Worker:
    def __init__(
        self,
        queue: RedisStreamQueue,
        task_registry: TaskRegistry,
        config: WorkerConfig | None = None,
        worker_id: str | None = None,
    ) -> None:
        self.queue = queue
        self.task_registry = task_registry
        self.config = WorkerConfig.from_settings() if config is None else config
        self.worker_id = uuid4().hex if worker_id is None else worker_id
        if not self.worker_id:
            raise ValueError("worker_id must not be empty")
        self.directory = WorkerDirectory(queue.redis)
        self.leases = ExecutionLeaseManager(queue.redis, queue.queue_name)
        self._stop_event = asyncio.Event()
        self._started = False

    def request_stop(self) -> None:
        """Stop taking new messages and drain currently executing handlers."""
        self._stop_event.set()

    async def run(self) -> None:
        if self._started:
            raise RuntimeError("a Worker instance can only be run once")
        self._started = True
        await self.queue.ensure_group()
        await self.directory.heartbeat(self.worker_id, self.config.heartbeat_ttl_ms)

        heartbeat_task = asyncio.create_task(self._heartbeat_loop())
        consumer_tasks = [
            asyncio.create_task(self._consume(slot))
            for slot in range(self.config.concurrency)
        ]
        stop_task = asyncio.create_task(self._stop_event.wait())
        try:
            done, _ = await asyncio.wait(
                [*consumer_tasks, heartbeat_task, stop_task],
                return_when=asyncio.FIRST_COMPLETED,
            )
            if stop_task not in done:
                for task in done:
                    task.result()
                raise RuntimeError("worker background task exited unexpectedly")
            await asyncio.gather(*consumer_tasks)
        finally:
            self._stop_event.set()
            await asyncio.gather(*consumer_tasks, return_exceptions=True)
            heartbeat_task.cancel()
            await asyncio.gather(heartbeat_task, return_exceptions=True)
            if not stop_task.done():
                stop_task.cancel()
                await asyncio.gather(stop_task, return_exceptions=True)
            await self.directory.unregister(self.worker_id)

    async def _heartbeat_loop(self) -> None:
        while True:
            await asyncio.sleep(self.config.heartbeat_interval_seconds)
            await self.directory.heartbeat(self.worker_id, self.config.heartbeat_ttl_ms)

    async def _consume(self, slot: int) -> None:
        consumer_name = f"{self.worker_id}:{slot}"
        next_recovery_check = time.monotonic() + self.config.recovery_check_interval_seconds
        while not self._stop_event.is_set():
            if time.monotonic() >= next_recovery_check:
                recovered = await self.queue.recover_abandoned(
                    consumer_name,
                    min_idle_ms=self.config.recovery_idle_ms,
                    count=1,
                )
                next_recovery_check = (
                    time.monotonic() + self.config.recovery_check_interval_seconds
                )
                if recovered:
                    await self._process(recovered[0])
                    continue

            message = await self.queue.read_next(consumer_name)
            if message is None:
                try:
                    await asyncio.wait_for(
                        self._stop_event.wait(),
                        timeout=self.config.poll_interval_seconds,
                    )
                except TimeoutError:
                    pass
                continue
            await self._process(message)

    async def _process(self, message: QueueMessage) -> None:
        lease = await self.leases.acquire(
            message.job_id,
            self.worker_id,
            self.config.execution_lease_ttl_ms,
        )
        if lease is None:
            return

        try:
            handler = self.task_registry.resolve(message.payload.get("task_type"))
            await self._execute_with_lease(handler, message, lease)
            if not await self.leases.renew(lease, self.config.execution_lease_ttl_ms):
                raise RuntimeError(f"execution lease lost for job {message.job_id!r}")
            if not await self.queue.acknowledge(message):
                logger.warning(
                    "Worker %s finished job %s but its queue message was already acknowledged",
                    self.worker_id,
                    message.job_id,
                )
        except Exception:
            logger.exception(
                "Worker %s failed to process job %s; leaving its message pending",
                self.worker_id,
                message.job_id,
            )
        finally:
            await self.leases.release(lease)

    async def _execute_with_lease(
        self,
        handler: TaskHandler,
        message: QueueMessage,
        lease: ExecutionLease,
    ) -> None:
        task_context = TaskContext(
            job_id=message.job_id,
            worker_id=self.worker_id,
            fencing_token=lease.fencing_token,
        )
        handler_task = asyncio.create_task(handler(task_context, message.payload))
        try:
            while True:
                done, _ = await asyncio.wait(
                    [handler_task],
                    timeout=self.config.lease_renew_interval_seconds,
                )
                if done:
                    handler_task.result()
                    return
                if not await self.leases.renew(
                    lease, self.config.execution_lease_ttl_ms
                ):
                    raise RuntimeError(f"execution lease lost for job {message.job_id!r}")
        finally:
            if not handler_task.done():
                handler_task.cancel()
                await asyncio.gather(handler_task, return_exceptions=True)
