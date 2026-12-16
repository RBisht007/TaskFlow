import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from uuid import UUID, uuid4

import fakeredis.aioredis
import pytest
from prometheus_client import REGISTRY
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.sql.dml import Update
from sqlalchemy.sql.selectable import Select

from taskflow.db.models import Job, JobAttempt, OutboxEvent, Schedule
from taskflow.queue import Priority, RedisStreamQueue
from taskflow.retries import RetryDisposition, RetryManager, RetryPolicy
from taskflow.scheduler import TaskScheduler
from taskflow.workers.jobs import JobExecution


class _Result:
    def __init__(
        self, value: UUID | None = None, rows: list[tuple[Any, ...]] | None = None
    ) -> None:
        self.value = value
        self.rows = [] if rows is None else rows

    def scalar_one_or_none(self) -> UUID | None:
        return self.value

    def all(self) -> list[tuple[Any, ...]]:
        return self.rows


class _Transaction:
    async def __aenter__(self) -> "_Transaction":
        return self

    async def __aexit__(self, *_: object) -> None:
        return None


def _bound_values(statement: Any) -> list[Any]:
    values = []
    for criterion in getattr(statement, "_where_criteria", ()):
        right = getattr(criterion, "right", None)
        value = getattr(right, "value", None)
        if value is not None:
            values.append(value)
    return values


class _MemoryDatabase:
    def __init__(self) -> None:
        self.jobs: list[Job] = []
        self.attempts: list[JobAttempt] = []
        self.schedules: list[Schedule] = []
        self.outbox: list[OutboxEvent] = []


class _MemorySession:
    def __init__(self, database: _MemoryDatabase) -> None:
        self.database = database

    async def __aenter__(self) -> "_MemorySession":
        return self

    async def __aexit__(self, *_: object) -> None:
        return None

    def begin(self) -> _Transaction:
        return _Transaction()

    def add(self, value: object) -> None:
        if isinstance(value, Job):
            self.database.jobs.append(value)
        elif isinstance(value, JobAttempt):
            self.database.attempts.append(value)
        elif isinstance(value, Schedule):
            self.database.schedules.append(value)
        elif isinstance(value, OutboxEvent):
            self.database.outbox.append(value)

    async def execute(self, statement: Any) -> _Result:
        if isinstance(statement, Update):
            return self._update(statement)
        if isinstance(statement, Select):
            table_name = getattr(statement.get_final_froms()[0], "name", "")
            if table_name == "jobs":
                rows = [
                    (job.id, job.available_at)
                    for job in self.database.jobs
                    if job.status == "queued"
                    and job.dispatched_at is None
                    and not any(
                        event.aggregate_id == job.id
                        and event.event_type == "job.queued"
                        and event.status in {"pending", "publishing"}
                        for event in self.database.outbox
                    )
                ]
            else:
                rows = [
                    (schedule.id, schedule.next_run_at)
                    for schedule in self.database.schedules
                    if schedule.enabled
                ]
            return _Result(rows=rows)
        return _Result()

    async def scalar(self, statement: Any) -> object | None:
        table_name = getattr(statement.get_final_froms()[0], "name", "")
        values = _bound_values(statement)
        entity_id = next((value for value in values if isinstance(value, UUID)), None)
        if entity_id is None:
            return None
        entities: list[Any]
        if table_name == "jobs":
            entities = self.database.jobs
        elif table_name == "job_attempts":
            entities = self.database.attempts
        else:
            entities = self.database.schedules
        return next((entity for entity in entities if entity.id == entity_id), None)

    def _update(self, statement: Update) -> _Result:
        table_name = getattr(statement.table, "name", "")
        entities: list[Any]
        if table_name == "jobs":
            entities = self.database.jobs
        elif table_name == "outbox_events":
            entities = self.database.outbox
        else:
            entities = self.database.schedules
        values = _bound_values(statement)
        entity_id = next((value for value in values if isinstance(value, UUID)), None)
        target = next(
            (entity for entity in entities if entity.id == entity_id),
            None,
        )
        if target is None:
            return _Result()
        for column, value in (statement._values or {}).items():
            attribute = str(getattr(column, "key", column))
            setattr(target, attribute, getattr(value, "value", value))
        return _Result(target.id)


class _MemorySessionFactory:
    def __init__(self, database: _MemoryDatabase) -> None:
        self.database = database

    def __call__(self) -> _MemorySession:
        return _MemorySession(self.database)


def _sessions(database: _MemoryDatabase) -> async_sessionmaker[AsyncSession]:
    return cast(async_sessionmaker[AsyncSession], _MemorySessionFactory(database))


def _job(run_at: datetime, payload: dict[str, Any] | None = None) -> Job:
    return Job(
        id=uuid4(),
        tenant_id=uuid4(),
        queue_name="default",
        status="queued",
        payload={"task_type": "work"} if payload is None else payload,
        available_at=run_at,
        dispatched_at=None,
    )


@pytest.fixture
async def redis_client() -> AsyncIterator[fakeredis.aioredis.FakeRedis]:
    client = fakeredis.aioredis.FakeRedis(decode_responses=True)
    yield client
    await client.aclose()


def _scheduler(
    redis_client: fakeredis.aioredis.FakeRedis,
    database: _MemoryDatabase,
    *,
    scheduler_id: str | None = None,
) -> TaskScheduler:
    queue = RedisStreamQueue(redis_client)
    return TaskScheduler(
        redis_client,
        queue,
        _sessions(database),
        scheduler_id=scheduler_id,
        lease_seconds=0.1,
        recovery_interval_seconds=0.1,
    )


@pytest.mark.asyncio
async def test_delayed_job_zset_dispatch_and_recovery(
    redis_client: fakeredis.aioredis.FakeRedis,
) -> None:
    database = _MemoryDatabase()
    job = _job(datetime.now(UTC) - timedelta(seconds=1))
    database.jobs.append(job)
    scheduler = _scheduler(redis_client, database)

    assert await scheduler.run_once() == 1
    assert job.dispatched_at is not None
    assert await redis_client.zcard(scheduler.job_schedule_key) == 0
    assert await redis_client.xlen(scheduler.queue.stream_name(Priority.NORMAL)) == 1

    await redis_client.delete(scheduler.job_schedule_key)
    scheduler._last_recovery = 0
    assert await scheduler.run_once() == 0
    assert await redis_client.xlen(scheduler.queue.stream_name(Priority.NORMAL)) == 1


@pytest.mark.asyncio
async def test_scheduler_leaves_outbox_owned_jobs_to_the_outbox_publisher(
    redis_client: fakeredis.aioredis.FakeRedis,
) -> None:
    database = _MemoryDatabase()
    job = _job(datetime.now(UTC) - timedelta(seconds=1))
    database.jobs.append(job)
    database.outbox.append(
        OutboxEvent(
            id=uuid4(),
            tenant_id=job.tenant_id,
            event_type="job.queued",
            aggregate_id=job.id,
            payload=dict(job.payload),
            status="pending",
            attempts=0,
            available_at=datetime.now(UTC),
        )
    )
    scheduler = _scheduler(redis_client, database)

    assert await scheduler.run_once() == 0
    assert await redis_client.zscore(scheduler.job_schedule_key, str(job.id)) is None
    assert await redis_client.xlen(scheduler.queue.stream_name(Priority.NORMAL)) == 0


@pytest.mark.asyncio
async def test_scheduler_instances_coordinate_due_dispatch(
    redis_client: fakeredis.aioredis.FakeRedis,
) -> None:
    database = _MemoryDatabase()
    database.jobs.append(_job(datetime.now(UTC) - timedelta(seconds=1)))
    schedulers = [
        _scheduler(redis_client, database, scheduler_id=f"scheduler-{index}")
        for index in range(2)
    ]

    results = await asyncio.gather(*(scheduler.run_once() for scheduler in schedulers))

    assert sum(results) == 1
    assert await redis_client.xlen(schedulers[0].queue.stream_name(Priority.NORMAL)) == 1


@pytest.mark.asyncio
async def test_schedule_uses_local_timezone_and_advances_cron(
    redis_client: fakeredis.aioredis.FakeRedis,
) -> None:
    database = _MemoryDatabase()
    scheduler = _scheduler(redis_client, database)
    start = datetime(2025, 1, 1, 17, 0, tzinfo=UTC)
    schedule_id = await scheduler.create_schedule(
        uuid4(),
        "morning-work",
        "30 9 * * *",
        "America/Los_Angeles",
        {"task_type": "work"},
        start_at=start,
    )

    schedule = database.schedules[0]
    assert schedule.id == schedule_id
    assert schedule.next_run_at == datetime(2025, 1, 1, 17, 30, tzinfo=UTC)
    assert await redis_client.zscore(scheduler.cron_schedule_key, str(schedule_id)) == (
        schedule.next_run_at.timestamp()
    )

    schedule.next_run_at = datetime.now(UTC) - timedelta(seconds=1)
    scheduler._last_recovery = 0
    assert await scheduler.run_once() == 1
    assert len(database.jobs) == 1
    assert database.jobs[0].priority == 1
    assert len(database.outbox) == 1
    assert schedule.last_run_at is not None
    assert schedule.next_run_at > schedule.last_run_at


@pytest.mark.asyncio
async def test_cron_next_run_uses_the_dst_offset_for_its_local_timezone(
    redis_client: fakeredis.aioredis.FakeRedis,
) -> None:
    database = _MemoryDatabase()
    scheduler = _scheduler(redis_client, database)
    schedule_id = await scheduler.create_schedule(
        uuid4(),
        "dst-report",
        "30 9 * * *",
        "America/Los_Angeles",
        {"task_type": "work"},
        start_at=datetime(2025, 3, 8, 17, 0, tzinfo=UTC),
    )
    schedule = database.schedules[0]

    assert schedule.next_run_at == datetime(2025, 3, 8, 17, 30, tzinfo=UTC)
    assert await scheduler._run_due_schedule(
        schedule_id, datetime(2025, 3, 8, 17, 31, tzinfo=UTC)
    )
    assert schedule.next_run_at == datetime(2025, 3, 9, 16, 30, tzinfo=UTC)


@pytest.mark.asyncio
async def test_job_and_cron_cancellation_are_persisted_and_removed_from_zsets(
    redis_client: fakeredis.aioredis.FakeRedis,
) -> None:
    database = _MemoryDatabase()
    job = _job(datetime.now(UTC) + timedelta(hours=1))
    database.jobs.append(job)
    scheduler = _scheduler(redis_client, database)
    await scheduler.index_job(job.id, job.available_at)
    schedule_id = await scheduler.create_schedule(
        uuid4(),
        "cancel-me",
        "0 * * * *",
        "UTC",
        {"task_type": "work"},
    )

    assert await scheduler.cancel_job(job.id)
    assert job.status == "cancelled"
    assert await redis_client.zscore(scheduler.job_schedule_key, str(job.id)) is None
    assert await scheduler.cancel_schedule(schedule_id)
    assert not database.schedules[0].enabled
    assert await redis_client.zscore(scheduler.cron_schedule_key, str(schedule_id)) is None


def test_retry_policy_caps_exponential_backoff_with_jitter() -> None:
    policy = RetryPolicy(
        max_attempts=5,
        base_delay_seconds=2,
        max_delay_seconds=10,
        jitter_ratio=0.25,
    )

    assert policy.delay_seconds(1, lambda low, high: min(low, high)) == 1.5
    assert policy.delay_seconds(2, lambda low, high: max(low, high)) == 5
    assert policy.delay_seconds(20, lambda low, high: max(low, high)) == 10


@pytest.mark.asyncio
async def test_scheduler_rejects_naive_run_times_and_invalid_timezones(
    redis_client: fakeredis.aioredis.FakeRedis,
) -> None:
    scheduler = _scheduler(redis_client, _MemoryDatabase())

    with pytest.raises(ValueError, match="timezone-aware"):
        await scheduler.schedule_job(uuid4(), datetime(2025, 1, 1))
    with pytest.raises(ValueError, match="unknown schedule timezone"):
        await scheduler.create_schedule(
            uuid4(),
            "bad-timezone",
            "0 * * * *",
            "Not/A_Timezone",
            {"task_type": "work"},
        )


@pytest.mark.asyncio
async def test_retry_reschedules_and_exhaustion_routes_durable_dlq_event(
    redis_client: fakeredis.aioredis.FakeRedis,
) -> None:
    retries_before = REGISTRY.get_sample_value("taskflow_jobs_retried_total") or 0
    database = _MemoryDatabase()
    scheduler = _scheduler(redis_client, database)
    job = Job(
        id=uuid4(),
        tenant_id=uuid4(),
        queue_name="default",
        status="running",
        locked_by="worker-1",
        payload={"task_type": "work"},
        available_at=datetime.now(UTC),
        dispatched_at=datetime.now(UTC),
    )
    first_attempt = JobAttempt(
        id=uuid4(),
        job_id=job.id,
        attempt_number=1,
        status="running",
    )
    database.jobs.append(job)
    database.attempts.append(first_attempt)
    execution = JobExecution(job.id, first_attempt.id, dict(job.payload))
    manager = RetryManager(
        _sessions(database),
        scheduler,
        RetryPolicy(max_attempts=2, base_delay_seconds=2, max_delay_seconds=2, jitter_ratio=0),
        random_value=lambda low, high: (low + high) / 2,
    )

    retry = await manager.handle_failure(execution, "worker-1", "temporary")

    assert retry.disposition is RetryDisposition.RETRY_SCHEDULED
    assert REGISTRY.get_sample_value("taskflow_jobs_retried_total") == retries_before + 1
    assert job.status == "queued"
    assert job.dispatched_at is None
    assert first_attempt.status == "failed"
    assert await redis_client.zscore(scheduler.job_schedule_key, str(job.id)) == pytest.approx(
        job.available_at.timestamp()
    )

    second_attempt = JobAttempt(
        id=uuid4(),
        job_id=job.id,
        attempt_number=2,
        status="running",
    )
    database.attempts.append(second_attempt)
    job.status = "running"
    job.locked_by = "worker-1"
    dead_letter = await manager.handle_failure(
        JobExecution(job.id, second_attempt.id, dict(job.payload)),
        "worker-1",
        "permanent",
    )

    assert dead_letter.disposition is RetryDisposition.DEAD_LETTERED
    assert job.status == "failed"
    assert database.outbox[0].event_type == "job.dead_letter"
    assert database.outbox[0].payload["attempt_count"] == 2
