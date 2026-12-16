"""Redis ZSET-backed delayed jobs and timezone-aware recurring schedules."""

import asyncio
import logging
import time
from datetime import UTC, datetime
from uuid import UUID, uuid4
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from croniter import croniter
from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from taskflow.config import settings
from taskflow.db.models import Job, OutboxEvent, Schedule
from taskflow.metrics import jobs_dispatched_total
from taskflow.queue import PRIORITY_LEVELS, Priority, RedisStreamQueue

logger = logging.getLogger(__name__)

_RENEW_LEASE_SCRIPT = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('PEXPIRE', KEYS[1], ARGV[2])
end
return 0
"""

_RELEASE_LEASE_SCRIPT = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
"""


def _utc_datetime(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("scheduled datetime must be timezone-aware")
    return value.astimezone(UTC)


class TaskScheduler:
    def __init__(
        self,
        redis: Redis,
        queue: RedisStreamQueue,
        sessions: async_sessionmaker[AsyncSession],
        *,
        scheduler_id: str | None = None,
        poll_interval_seconds: float | None = None,
        recovery_interval_seconds: float | None = None,
        lease_seconds: float | None = None,
        batch_size: int | None = None,
    ) -> None:
        self.redis = redis
        self.queue = queue
        self.sessions = sessions
        self.scheduler_id = uuid4().hex if scheduler_id is None else scheduler_id
        self.poll_interval_seconds = (
            settings.scheduler_poll_interval_seconds
            if poll_interval_seconds is None
            else poll_interval_seconds
        )
        self.recovery_interval_seconds = (
            settings.scheduler_recovery_interval_seconds
            if recovery_interval_seconds is None
            else recovery_interval_seconds
        )
        self.lease_seconds = (
            settings.scheduler_lease_seconds if lease_seconds is None else lease_seconds
        )
        self.batch_size = settings.scheduler_batch_size if batch_size is None else batch_size
        if not self.scheduler_id:
            raise ValueError("scheduler_id must not be empty")
        if min(
            self.poll_interval_seconds,
            self.recovery_interval_seconds,
            self.lease_seconds,
        ) <= 0:
            raise ValueError("scheduler durations must be positive")
        if self.batch_size < 1:
            raise ValueError("batch_size must be positive")

        prefix = f"taskflow:{queue.queue_name}:scheduler"
        self.job_schedule_key = f"{prefix}:jobs"
        self.cron_schedule_key = f"{prefix}:cron"
        self.lease_key = f"{prefix}:lease"
        self._renew_lease = redis.register_script(_RENEW_LEASE_SCRIPT)
        self._release_lease = redis.register_script(_RELEASE_LEASE_SCRIPT)
        self._last_recovery = 0.0

    async def schedule_job(self, job_id: str | UUID, run_at: datetime) -> bool:
        parsed_id = UUID(str(job_id))
        scheduled_at = _utc_datetime(run_at)
        async with self.sessions() as session, session.begin():
            result = await session.execute(
                update(Job)
                .where(
                    Job.id == parsed_id,
                    Job.queue_name == self.queue.queue_name,
                    Job.status == "queued",
                )
                .values(
                    available_at=scheduled_at,
                    dispatched_at=None,
                    updated_at=datetime.now(UTC),
                )
                .returning(Job.id)
            )
            updated_id = result.scalar_one_or_none()
            if updated_id is not None:
                await session.execute(
                    update(OutboxEvent)
                    .where(
                        OutboxEvent.aggregate_id == parsed_id,
                        OutboxEvent.event_type == "job.queued",
                        OutboxEvent.status == "pending",
                    )
                    .values(available_at=scheduled_at)
                )
        if updated_id is None:
            return False
        await self.index_job(parsed_id, scheduled_at)
        return True

    async def index_job(self, job_id: str | UUID, run_at: datetime) -> None:
        parsed_id = UUID(str(job_id))
        scheduled_at = _utc_datetime(run_at)
        await self.redis.zadd(self.job_schedule_key, {str(parsed_id): scheduled_at.timestamp()})

    async def cancel_job(self, job_id: str | UUID) -> bool:
        parsed_id = UUID(str(job_id))
        async with self.sessions() as session, session.begin():
            result = await session.execute(
                update(Job)
                .where(
                    Job.id == parsed_id,
                    Job.queue_name == self.queue.queue_name,
                    Job.status == "queued",
                )
                .values(status="cancelled", updated_at=datetime.now(UTC))
                .returning(Job.id)
            )
            cancelled_id = result.scalar_one_or_none()
            if cancelled_id is not None:
                await session.execute(
                    update(OutboxEvent)
                    .where(
                        OutboxEvent.aggregate_id == parsed_id,
                        OutboxEvent.event_type == "job.queued",
                        OutboxEvent.status == "pending",
                    )
                    .values(
                        status="failed",
                        last_error="Job was cancelled before dispatch",
                    )
                )
        await self.redis.zrem(self.job_schedule_key, str(parsed_id))
        return cancelled_id is not None

    async def create_schedule(
        self,
        tenant_id: UUID,
        name: str,
        cron_expression: str,
        timezone: str,
        payload: dict[str, object],
        *,
        queue_name: str | None = None,
        start_at: datetime | None = None,
    ) -> UUID:
        if not name:
            raise ValueError("schedule name must not be empty")
        if not croniter.is_valid(cron_expression):
            raise ValueError("invalid cron expression")
        selected_queue = self.queue.queue_name if queue_name is None else queue_name
        if selected_queue != self.queue.queue_name:
            raise ValueError("schedule queue_name must match this scheduler's queue")
        priority_value = payload.get("priority", Priority.NORMAL.value)
        if not isinstance(priority_value, str):
            raise ValueError("schedule priority must be a string")
        Priority(priority_value)
        try:
            schedule_timezone = ZoneInfo(timezone)
        except ZoneInfoNotFoundError as error:
            raise ValueError(f"unknown schedule timezone: {timezone}") from error

        anchor = datetime.now(schedule_timezone) if start_at is None else _utc_datetime(
            start_at
        ).astimezone(schedule_timezone)
        next_run_at = croniter(cron_expression, anchor).get_next(datetime)
        next_run_at = _utc_datetime(next_run_at)
        schedule = Schedule(
            id=uuid4(),
            tenant_id=tenant_id,
            name=name,
            queue_name=selected_queue,
            cron_expression=cron_expression,
            timezone=timezone,
            payload=dict(payload),
            enabled=True,
            next_run_at=next_run_at,
        )
        async with self.sessions() as session, session.begin():
            session.add(schedule)
        await self.redis.zadd(
            self.cron_schedule_key, {str(schedule.id): next_run_at.timestamp()}
        )
        return schedule.id

    async def cancel_schedule(self, schedule_id: str | UUID) -> bool:
        parsed_id = UUID(str(schedule_id))
        async with self.sessions() as session, session.begin():
            result = await session.execute(
                update(Schedule)
                .where(Schedule.id == parsed_id, Schedule.enabled.is_(True))
                .values(enabled=False, updated_at=datetime.now(UTC))
                .returning(Schedule.id)
            )
            cancelled_id = result.scalar_one_or_none()
        await self.redis.zrem(self.cron_schedule_key, str(parsed_id))
        return cancelled_id is not None

    async def run_once(self) -> int:
        lease_ms = max(1, int(self.lease_seconds * 1000))
        acquired = await self.redis.set(
            self.lease_key, self.scheduler_id, nx=True, px=lease_ms
        )
        if not acquired:
            return 0

        lease_lost = asyncio.Event()
        renewal = asyncio.create_task(self._renew_loop(lease_ms, lease_lost))
        try:
            if time.monotonic() - self._last_recovery >= self.recovery_interval_seconds:
                await self._reconcile()
                self._last_recovery = time.monotonic()
            return await self._dispatch_due(lease_lost)
        finally:
            renewal.cancel()
            await asyncio.gather(renewal, return_exceptions=True)
            await self._release_lease(keys=[self.lease_key], args=[self.scheduler_id])

    async def run(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            try:
                await self.run_once()
            except Exception:
                logger.exception("Scheduler %s cycle failed", self.scheduler_id)
            try:
                await asyncio.wait_for(
                    stop_event.wait(), timeout=self.poll_interval_seconds
                )
            except TimeoutError:
                pass

    async def _renew_loop(self, lease_ms: int, lease_lost: asyncio.Event) -> None:
        interval = max(0.01, self.lease_seconds / 3)
        while True:
            await asyncio.sleep(interval)
            try:
                renewed = await self._renew_lease(
                    keys=[self.lease_key], args=[self.scheduler_id, lease_ms]
                )
            except RedisError:
                logger.exception("Scheduler %s could not renew its Redis lease", self.scheduler_id)
                lease_lost.set()
                return
            if not int(renewed):
                lease_lost.set()
                return

    async def _reconcile(self) -> None:
        async with self.sessions() as session:
            job_query = (
                select(Job.id, Job.available_at).where(
                    Job.queue_name == self.queue.queue_name,
                    Job.status == "queued",
                    Job.dispatched_at.is_(None),
                    ~select(OutboxEvent.id)
                    .where(
                        OutboxEvent.aggregate_id == Job.id,
                        OutboxEvent.event_type == "job.queued",
                        OutboxEvent.status.in_(("pending", "publishing")),
                    )
                    .exists(),
                )
            )
            offset = 0
            while True:
                jobs = await session.execute(
                    job_query.order_by(Job.available_at, Job.id)
                    .limit(self.batch_size)
                    .offset(offset)
                )
                rows = jobs.all()
                if rows:
                    await self.redis.zadd(
                        self.job_schedule_key,
                        {
                            str(job_id): _utc_datetime(available_at).timestamp()
                            for job_id, available_at in rows
                        },
                    )
                if len(rows) < self.batch_size:
                    break
                offset += len(rows)

            schedule_query = select(Schedule.id, Schedule.next_run_at).where(
                    Schedule.queue_name == self.queue.queue_name,
                    Schedule.enabled.is_(True),
                )
            offset = 0
            while True:
                schedules = await session.execute(
                    schedule_query.order_by(Schedule.next_run_at, Schedule.id)
                    .limit(self.batch_size)
                    .offset(offset)
                )
                rows = schedules.all()
                if rows:
                    await self.redis.zadd(
                        self.cron_schedule_key,
                        {
                            str(schedule_id): _utc_datetime(next_run_at).timestamp()
                            for schedule_id, next_run_at in rows
                        },
                    )
                if len(rows) < self.batch_size:
                    break
                offset += len(rows)

    async def _dispatch_due(self, lease_lost: asyncio.Event) -> int:
        now = datetime.now(UTC)
        maximum = now.timestamp()
        jobs = await self.redis.zrangebyscore(
            self.job_schedule_key, "-inf", maximum, start=0, num=self.batch_size
        )
        dispatched = 0
        for raw_job_id in jobs:
            if lease_lost.is_set():
                break
            job_id = UUID(str(raw_job_id))
            async with self.sessions() as session:
                job = await session.scalar(
                    select(Job).where(
                        Job.id == job_id,
                        Job.queue_name == self.queue.queue_name,
                        Job.status == "queued",
                        Job.dispatched_at.is_(None),
                        ~select(OutboxEvent.id)
                        .where(
                            OutboxEvent.aggregate_id == Job.id,
                            OutboxEvent.event_type == "job.queued",
                            OutboxEvent.status.in_(("pending", "publishing")),
                        )
                        .exists(),
                    )
                )
            if job is None:
                await self.redis.zrem(self.job_schedule_key, str(job_id))
                continue
            run_at = _utc_datetime(job.available_at)
            if run_at > now:
                await self.redis.zadd(
                    self.job_schedule_key, {str(job_id): run_at.timestamp()}
                )
                continue
            priority = Priority(job.payload.get("priority", Priority.NORMAL.value))
            await self.queue.enqueue(str(job.id), dict(job.payload), priority)
            jobs_dispatched_total.labels("scheduler").inc()
            async with self.sessions() as session, session.begin():
                await session.execute(
                    update(Job)
                    .where(
                        Job.id == job_id,
                        Job.status == "queued",
                        Job.dispatched_at.is_(None),
                    )
                    .values(dispatched_at=datetime.now(UTC))
                )
            await self.redis.zrem(self.job_schedule_key, str(job_id))
            dispatched += 1

        schedules = await self.redis.zrangebyscore(
            self.cron_schedule_key, "-inf", maximum, start=0, num=self.batch_size
        )
        for raw_schedule_id in schedules:
            if lease_lost.is_set():
                break
            if await self._run_due_schedule(UUID(str(raw_schedule_id)), now):
                dispatched += 1
        return dispatched

    async def _run_due_schedule(self, schedule_id: UUID, now: datetime) -> bool:
        next_run_at: datetime | None = None
        should_remove = False
        dispatched = False
        async with self.sessions() as session, session.begin():
            schedule = await session.scalar(
                select(Schedule)
                .where(
                    Schedule.id == schedule_id,
                    Schedule.queue_name == self.queue.queue_name,
                    Schedule.enabled.is_(True),
                )
                .with_for_update(skip_locked=True)
            )
            if schedule is None:
                should_remove = True
            else:
                due_at = _utc_datetime(schedule.next_run_at)
                if due_at > now:
                    next_run_at = due_at
                else:
                    try:
                        timezone = ZoneInfo(schedule.timezone)
                    except ZoneInfoNotFoundError as error:
                        raise ValueError(
                            f"schedule {schedule.id} has unknown timezone "
                            f"{schedule.timezone!r}"
                        ) from error
                    next_local = croniter(
                        schedule.cron_expression, due_at.astimezone(timezone)
                    ).get_next(datetime)
                    next_run_at = _utc_datetime(next_local)
                    job_id = uuid4()
                    priority = Priority(schedule.payload.get("priority", Priority.NORMAL.value))
                    session.add(
                        Job(
                            id=job_id,
                            tenant_id=schedule.tenant_id,
                            queue_name=schedule.queue_name,
                            status="queued",
                            priority=PRIORITY_LEVELS[priority],
                            payload=dict(schedule.payload),
                            available_at=due_at,
                        )
                    )
                    session.add(
                        OutboxEvent(
                            id=uuid4(),
                            tenant_id=schedule.tenant_id,
                            event_type="job.queued",
                            aggregate_id=job_id,
                            payload=dict(schedule.payload),
                            status="pending",
                            attempts=0,
                            available_at=now,
                        )
                    )
                    schedule.last_run_at = due_at
                    schedule.next_run_at = next_run_at
                    dispatched = True
        if should_remove:
            await self.redis.zrem(self.cron_schedule_key, str(schedule_id))
            return False
        if next_run_at is not None:
            await self.redis.zadd(
                self.cron_schedule_key,
                {str(schedule_id): next_run_at.timestamp()},
            )
        return dispatched
