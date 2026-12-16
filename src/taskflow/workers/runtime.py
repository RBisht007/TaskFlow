"""Async worker runtime for independently launched TaskFlow worker processes."""

import asyncio
import logging
import time
from dataclasses import dataclass, replace
from uuid import uuid4

from redis.asyncio import Redis
from redis.exceptions import RedisError

from taskflow.config import settings
from taskflow.db.session import SessionFactory
from taskflow.metrics import (
    job_attempts_total,
    jobs_completed_total,
    jobs_failed_total,
    observe_job_execution,
    workers_up,
)
from taskflow.queue import QueueMessage, RedisStreamQueue
from taskflow.retries import RetryDisposition, RetryManager, RetryPolicy
from taskflow.scheduler import TaskScheduler
from taskflow.workers.jobs import DurableJobStore, JobExecution, JobStore
from taskflow.workers.leases import ExecutionLease, ExecutionLeaseManager
from taskflow.workers.registry import TaskContext, TaskHandler, TaskRegistry

logger = logging.getLogger(__name__)


class _ExecutionLeaseLost(RuntimeError):
    pass


class _ExecutionTimedOut(TimeoutError):
    pass


@dataclass(frozen=True, slots=True)
class WorkerConfig:
    concurrency: int = 4
    poll_interval_seconds: float = 0.1
    heartbeat_interval_seconds: float = 5
    heartbeat_ttl_seconds: float = 15
    execution_lease_seconds: float = 30
    lease_renew_interval_seconds: float = 10
    execution_timeout_seconds: float = 60
    stale_worker_timeout_seconds: float = 120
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
            self.execution_timeout_seconds,
            self.stale_worker_timeout_seconds,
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
        if self.stale_worker_timeout_seconds <= self.execution_timeout_seconds:
            raise ValueError("stale worker timeout must exceed the execution timeout")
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
            execution_timeout_seconds=settings.worker_execution_timeout_seconds,
            stale_worker_timeout_seconds=settings.worker_stale_after_seconds,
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
        job_store: JobStore | None = None,
        retry_manager: RetryManager | None = None,
    ) -> None:
        self.queue = queue
        self.task_registry = task_registry
        self.config = WorkerConfig.from_settings() if config is None else config
        self.worker_id = uuid4().hex if worker_id is None else worker_id
        if not self.worker_id:
            raise ValueError("worker_id must not be empty")
        use_durable_store = job_store is None
        self.job_store = (
            DurableJobStore(
                SessionFactory,
                stale_after_seconds=self.config.stale_worker_timeout_seconds,
            )
            if job_store is None
            else job_store
        )
        self.directory = WorkerDirectory(queue.redis)
        self.leases = ExecutionLeaseManager(queue.redis, queue.queue_name)
        self.scheduler = (
            TaskScheduler(queue.redis, queue, SessionFactory) if use_durable_store else None
        )
        self.retry_manager = retry_manager
        if self.retry_manager is None and self.scheduler is not None:
            self.retry_manager = RetryManager(
                SessionFactory, self.scheduler, RetryPolicy.from_settings()
            )
        self._stop_event = asyncio.Event()
        self._started = False

    def request_stop(self) -> None:
        """Stop taking new messages and drain currently executing handlers."""
        self._stop_event.set()

    async def run(self) -> None:
        if self._started:
            raise RuntimeError("a Worker instance can only be run once")
        self._started = True
        while not self._stop_event.is_set():
            try:
                await self.queue.ensure_group()
                await self.directory.heartbeat(self.worker_id, self.config.heartbeat_ttl_ms)
                break
            except Exception:
                logger.exception(
                    "Worker %s could not connect to Redis during startup", self.worker_id
                )
                await self._wait_before_retry()

        workers_up.labels(self.worker_id).set(1)
        heartbeat_task = asyncio.create_task(self._heartbeat_loop())
        consumer_tasks = [
            asyncio.create_task(self._consume(slot)) for slot in range(self.config.concurrency)
        ]
        scheduler_task = (
            asyncio.create_task(self.scheduler.run(self._stop_event))
            if self.scheduler is not None
            else None
        )
        stop_task = asyncio.create_task(self._stop_event.wait())
        background_tasks = [*consumer_tasks, heartbeat_task, stop_task]
        if scheduler_task is not None:
            background_tasks.append(scheduler_task)
        try:
            done, _ = await asyncio.wait(
                background_tasks,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if stop_task not in done:
                for task in done:
                    task.result()
                raise RuntimeError("worker background task exited unexpectedly")
            await asyncio.gather(*consumer_tasks)
        finally:
            self._stop_event.set()
            workers_up.labels(self.worker_id).set(0)
            await asyncio.gather(*consumer_tasks, return_exceptions=True)
            if scheduler_task is not None:
                await asyncio.gather(scheduler_task, return_exceptions=True)
            heartbeat_task.cancel()
            await asyncio.gather(heartbeat_task, return_exceptions=True)
            if not stop_task.done():
                stop_task.cancel()
                await asyncio.gather(stop_task, return_exceptions=True)
            try:
                await self.directory.unregister(self.worker_id)
            except Exception:
                logger.exception("Worker %s could not remove its Redis heartbeat", self.worker_id)

    async def _heartbeat_loop(self) -> None:
        while True:
            await asyncio.sleep(self.config.heartbeat_interval_seconds)
            try:
                await self.directory.heartbeat(self.worker_id, self.config.heartbeat_ttl_ms)
            except Exception:
                workers_up.labels(self.worker_id).set(0)
                logger.exception("Worker %s could not refresh its Redis heartbeat", self.worker_id)
            else:
                workers_up.labels(self.worker_id).set(1)

    async def _wait_before_retry(self) -> None:
        try:
            await asyncio.wait_for(
                self._stop_event.wait(), timeout=self.config.poll_interval_seconds
            )
        except TimeoutError:
            pass

    async def _consume(self, slot: int) -> None:
        consumer_name = f"{self.worker_id}:{slot}"
        next_recovery_check = time.monotonic() + self.config.recovery_check_interval_seconds
        while not self._stop_event.is_set():
            try:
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
                    await self._wait_before_retry()
                    continue
                await self._process(message)
            except Exception:
                logger.exception(
                    "Worker %s encountered a transient processing error", self.worker_id
                )
                await self._wait_before_retry()

    async def _process(self, message: QueueMessage) -> None:
        lease = await self.leases.acquire(
            message.job_id,
            self.worker_id,
            self.config.execution_lease_ttl_ms,
        )
        if lease is None:
            return

        try:
            claim = await self.job_store.claim(message.job_id, message.queue_name, self.worker_id)
            if claim.execution is None:
                if claim.acknowledge_message and not await self.queue.acknowledge(message):
                    logger.debug(
                        "Duplicate message for job %s was already acknowledged", message.job_id
                    )
                return

            execution = claim.execution
            durable_message = replace(message, payload=execution.payload)
            with observe_job_execution(self.worker_id):
                try:
                    handler = self.task_registry.resolve(durable_message.payload.get("task_type"))
                    await self._execute_with_lease(handler, durable_message, lease)
                except _ExecutionLeaseLost:
                    logger.warning(
                        "Worker %s lost its lease for job %s", self.worker_id, message.job_id
                    )
                    return
                except _ExecutionTimedOut:
                    if await self._record_failure(
                        execution,
                        f"Execution exceeded {self.config.execution_timeout_seconds}s",
                    ):
                        await self.queue.acknowledge(message)
                    logger.warning("Job %s exceeded its execution timeout", message.job_id)
                    return
                except Exception as error:
                    if await self._record_failure(execution, str(error)):
                        await self.queue.acknowledge(message)
                    logger.exception("Task handler failed for job %s", message.job_id)
                    return

                try:
                    lease_renewed = await self.leases.renew(
                        lease, self.config.execution_lease_ttl_ms
                    )
                except RedisError as error:
                    raise _ExecutionLeaseLost("Redis lease renewal failed") from error
                if not lease_renewed:
                    raise _ExecutionLeaseLost(f"execution lease lost for job {message.job_id!r}")
                if not await self.job_store.succeed(execution, self.worker_id):
                    logger.warning(
                        "Worker %s lost durable ownership of job %s before completion",
                        self.worker_id,
                        message.job_id,
                    )
                    return
                job_attempts_total.labels("succeeded").inc()
                jobs_completed_total.inc()
                if not await self.queue.acknowledge(message):
                    logger.warning(
                        "Worker %s finished job %s but its queue message was already acknowledged",
                        self.worker_id,
                        message.job_id,
                    )
        finally:
            try:
                await self.leases.release(lease)
            except Exception:
                logger.exception("Worker %s could not release its execution lease", self.worker_id)

    async def _record_failure(self, execution: JobExecution, error: str) -> bool:
        if self.retry_manager is None:
            recorded = await self.job_store.fail(execution, self.worker_id, error)
            if recorded:
                job_attempts_total.labels("failed").inc()
                jobs_failed_total.inc()
            return recorded
        result = await self.retry_manager.handle_failure(execution, self.worker_id, error)
        if result.disposition is not RetryDisposition.OWNERSHIP_LOST:
            job_attempts_total.labels("failed").inc()
            if result.disposition is not RetryDisposition.RETRY_SCHEDULED:
                jobs_failed_total.inc()
        return result.disposition is not RetryDisposition.OWNERSHIP_LOST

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
        execution_timeout = asyncio.timeout(self.config.execution_timeout_seconds)
        try:
            try:
                async with execution_timeout:
                    while True:
                        done, _ = await asyncio.wait(
                            [handler_task],
                            timeout=self.config.lease_renew_interval_seconds,
                        )
                        if done:
                            handler_task.result()
                            return
                        try:
                            lease_renewed = await self.leases.renew(
                                lease, self.config.execution_lease_ttl_ms
                            )
                        except RedisError as error:
                            raise _ExecutionLeaseLost("Redis lease renewal failed") from error
                        if not lease_renewed:
                            raise _ExecutionLeaseLost(
                                f"execution lease lost for job {message.job_id!r}"
                            )
            except TimeoutError as error:
                if execution_timeout.expired():
                    raise _ExecutionTimedOut from error
                raise
        finally:
            if not handler_task.done():
                handler_task.cancel()
                await asyncio.gather(handler_task, return_exceptions=True)
