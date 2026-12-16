import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from uuid import UUID, uuid4

import fakeredis.aioredis
import pytest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.sql.dml import Update

from taskflow.db.models import Job, JobAttempt, OutboxEvent
from taskflow.outbox import OutboxPublisher
from taskflow.queue import Priority, RedisStreamQueue
from taskflow.workers.jobs import DurableJobStore, JobExecution


@pytest.fixture
async def redis_client() -> AsyncIterator[fakeredis.aioredis.FakeRedis]:
    client = fakeredis.aioredis.FakeRedis(decode_responses=True)
    yield client
    await client.aclose()


class _Result:
    def __init__(self, value: UUID | None = None) -> None:
        self.value = value

    def scalar_one_or_none(self) -> UUID | None:
        return self.value


class _Transaction:
    async def __aenter__(self) -> "_Transaction":
        return self

    async def __aexit__(self, *_: object) -> None:
        return None


class _FakeSession:
    def __init__(self, database: "_FakeDatabase") -> None:
        self.database = database

    async def __aenter__(self) -> "_FakeSession":
        return self

    async def __aexit__(self, *_: object) -> None:
        return None

    def begin(self) -> _Transaction:
        return _Transaction()

    async def scalar(self, _: object) -> object | None:
        return self.database.scalar_results.pop(0)

    async def scalars(self, statement: object) -> list[Any]:
        if self.database.scalar_list_results:
            return self.database.scalar_list_results.pop(0)
        if self.database.events:
            return [
                event
                for event in self.database.events
                if event.status == "pending"
                and event.available_at <= datetime.now(UTC)
                or event.status == "publishing"
                and event.locked_at is not None
                and event.locked_at <= datetime.now(UTC) - timedelta(seconds=30)
            ]
        return []

    def add(self, value: object) -> None:
        if isinstance(value, JobAttempt) and value.id is None:
            value.id = uuid4()
        self.database.added.append(value)

    async def flush(self) -> None:
        return None

    async def execute(self, statement: Any) -> _Result:
        if self.database.execute_errors:
            raise self.database.execute_errors.pop(0)
        if isinstance(statement, Update):
            values: dict[Any, Any] = statement._values or {}
            table_name = getattr(statement.table, "name", "")
            entities: list[Any]
            if table_name == "jobs":
                entities = self.database.jobs
            elif table_name == "outbox_events":
                entities = self.database.events
            else:
                entities = []
            criteria_values = [
                getattr(getattr(criterion, "right", None), "value", None)
                for criterion in statement._where_criteria
            ]
            entity_id = next(
                (value for value in criteria_values if isinstance(value, UUID)),
                None,
            )
            target = next(
                (entity for entity in entities if entity.id == entity_id),
                None,
            )
            if target is not None:
                for column, value in values.items():
                    setattr(
                        target,
                        str(getattr(column, "key", column)),
                        getattr(value, "value", value),
                    )
        if self.database.execute_results:
            return _Result(self.database.execute_results.pop(0))
        return _Result(uuid4())


class _FakeDatabase:
    def __init__(self) -> None:
        self.scalar_results: list[object | None] = []
        self.scalar_list_results: list[list[Any]] = []
        self.execute_results: list[UUID | None] = []
        self.execute_errors: list[Exception] = []
        self.added: list[object] = []
        self.events: list[OutboxEvent] = []
        self.jobs: list[Job] = []


class _FakeSessionFactory:
    def __init__(self, database: _FakeDatabase) -> None:
        self.database = database

    def __call__(self) -> _FakeSession:
        return _FakeSession(self.database)


def _session_factory(database: _FakeDatabase) -> async_sessionmaker[AsyncSession]:
    return cast(async_sessionmaker[AsyncSession], _FakeSessionFactory(database))


def _job(status: str = "queued", locked_at: datetime | None = None) -> Job:
    return Job(
        id=uuid4(),
        tenant_id=uuid4(),
        queue_name="default",
        status=status,
        payload={"task_type": "work"},
        locked_by="previous-worker" if status == "running" else None,
        locked_at=locked_at,
    )


@pytest.mark.asyncio
async def test_durable_claim_creates_attempt_and_uses_authoritative_job_payload() -> None:
    database = _FakeDatabase()
    job = _job()
    database.scalar_results = [job, 3]
    database.scalar_list_results = [[]]
    store = DurableJobStore(_session_factory(database))

    claim = await store.claim(str(job.id), "default", "worker-a")

    assert claim.execution is not None
    assert claim.execution.payload == {"task_type": "work"}
    assert job.status == "running"
    assert job.locked_by == "worker-a"
    attempt = database.added[0]
    assert isinstance(attempt, JobAttempt)
    assert attempt.attempt_number == 4
    assert attempt.status == "running"


@pytest.mark.asyncio
async def test_durable_claim_leaves_active_duplicate_pending_and_recovers_stale_worker() -> None:
    database = _FakeDatabase()
    active_job = _job("running", datetime.now(UTC))
    database.scalar_results = [active_job]
    store = DurableJobStore(_session_factory(database), stale_after_seconds=1)

    active_claim = await store.claim(str(active_job.id), "default", "worker-b")

    assert active_claim.execution is None
    assert not active_claim.acknowledge_message

    stale_job = _job("running", datetime.now(UTC) - timedelta(seconds=5))
    stale_attempt = JobAttempt(
        id=uuid4(),
        job_id=stale_job.id,
        attempt_number=1,
        status="running",
    )
    database.scalar_results = [stale_job, 1]
    database.scalar_list_results = [[stale_attempt]]

    recovered_claim = await store.claim(str(stale_job.id), "default", "worker-c")

    assert recovered_claim.execution is not None
    assert stale_job.status == "running"
    assert stale_job.locked_by == "worker-c"
    assert stale_attempt.status == "failed"
    assert stale_attempt.error_message
    new_attempt = database.added[-1]
    assert isinstance(new_attempt, JobAttempt)
    assert new_attempt.attempt_number == 2


@pytest.mark.asyncio
async def test_durable_finish_requires_current_worker_ownership() -> None:
    database = _FakeDatabase()
    job_id = uuid4()
    execution = JobExecution(job_id, uuid4(), {"task_type": "work"})
    database.execute_results = [None]
    store = DurableJobStore(_session_factory(database))

    assert not await store.succeed(execution, "stale-worker")
    assert len(database.execute_results) == 0


@pytest.mark.asyncio
async def test_durable_finish_persists_terminal_state_for_current_owner() -> None:
    database = _FakeDatabase()
    execution = JobExecution(uuid4(), uuid4(), {"task_type": "work"})
    store = DurableJobStore(_session_factory(database))

    assert await store.succeed(execution, "current-worker")


@pytest.mark.asyncio
async def test_outbox_publisher_publishes_to_redis_and_records_state(
    redis_client: fakeredis.aioredis.FakeRedis,
) -> None:
    database = _FakeDatabase()
    event = OutboxEvent(
        id=uuid4(),
        tenant_id=uuid4(),
        event_type="job.queued",
        aggregate_id=uuid4(),
        payload={"task_type": "work", "priority": "high"},
        status="pending",
        attempts=0,
        available_at=datetime.now(UTC),
        created_at=datetime.now(UTC),
    )
    database.events.append(event)
    job = Job(
        id=event.aggregate_id,
        tenant_id=event.tenant_id,
        queue_name="default",
        status="queued",
        payload=event.payload,
        available_at=datetime.now(UTC),
        dispatched_at=None,
    )
    database.jobs.append(job)
    queue = RedisStreamQueue(redis_client)
    publisher = OutboxPublisher(_session_factory(database), queue)

    assert await publisher.publish_once() == 1
    message = await queue.read_next("worker-a")

    assert message is not None
    assert message.job_id == str(event.aggregate_id)
    assert message.payload == event.payload
    assert message.priority is Priority.HIGH
    assert event.status == "published"
    assert event.attempts == 1
    assert job.dispatched_at is not None


@pytest.mark.asyncio
async def test_outbox_routes_dead_letter_events_to_the_dead_letter_stream(
    redis_client: fakeredis.aioredis.FakeRedis,
) -> None:
    database = _FakeDatabase()
    event = OutboxEvent(
        id=uuid4(),
        tenant_id=uuid4(),
        event_type="job.dead_letter",
        aggregate_id=uuid4(),
        payload={
            "payload": {"task_type": "work"},
            "error": "attempt limit reached",
            "attempt_count": 3,
        },
        status="pending",
        attempts=0,
        available_at=datetime.now(UTC),
        created_at=datetime.now(UTC),
    )
    database.events.append(event)
    queue = RedisStreamQueue(redis_client)
    publisher = OutboxPublisher(_session_factory(database), queue)

    assert await publisher.publish_once() == 1
    entries = await redis_client.xrange(queue.dead_letter_stream_name)

    assert event.status == "published"
    assert len(entries) == 1
    assert entries[0][1]["job_id"] == str(event.aggregate_id)
    assert entries[0][1]["error"] == "attempt limit reached"
    assert entries[0][1]["attempt_count"] == "3"


@pytest.mark.asyncio
async def test_outbox_retries_redis_failure_and_records_error(
    redis_client: fakeredis.aioredis.FakeRedis,
) -> None:
    database = _FakeDatabase()
    event = OutboxEvent(
        id=uuid4(),
        tenant_id=uuid4(),
        event_type="job.queued",
        aggregate_id=uuid4(),
        payload={"task_type": "work"},
        status="pending",
        attempts=0,
        available_at=datetime.now(UTC),
        created_at=datetime.now(UTC),
    )
    database.events.append(event)
    queue = RedisStreamQueue(redis_client)
    original_enqueue = queue.enqueue
    should_fail = True

    async def failing_enqueue(
        job_id: str, payload: dict[str, Any], priority: Priority = Priority.NORMAL
    ) -> str:
        nonlocal should_fail
        if should_fail:
            should_fail = False
            raise ConnectionError("Redis unavailable")
        return await original_enqueue(job_id, payload, priority)

    queue.enqueue = failing_enqueue  # type: ignore[method-assign]
    publisher = OutboxPublisher(_session_factory(database), queue, retry_delay_seconds=0.01)

    assert await publisher.publish_once() == 0
    assert event.status == "pending"
    assert "Redis unavailable" in (event.last_error or "")
    await asyncio.sleep(0.02)
    assert await publisher.publish_once() == 1
    assert event.status == "published"


@pytest.mark.asyncio
async def test_outbox_recovers_from_database_outage_after_redis_publish(
    redis_client: fakeredis.aioredis.FakeRedis,
) -> None:
    database = _FakeDatabase()
    event = OutboxEvent(
        id=uuid4(),
        tenant_id=uuid4(),
        event_type="job.queued",
        aggregate_id=uuid4(),
        payload={"task_type": "work"},
        status="pending",
        attempts=0,
        available_at=datetime.now(UTC),
        created_at=datetime.now(UTC),
    )
    database.events.append(event)
    database.execute_errors.append(ConnectionError("PostgreSQL unavailable"))
    queue = RedisStreamQueue(redis_client)
    publisher = OutboxPublisher(_session_factory(database), queue, retry_delay_seconds=0.01)

    assert await publisher.publish_once() == 0
    assert event.status == "pending"
    await asyncio.sleep(0.02)
    assert await publisher.publish_once() == 1

    stream_length = await redis_client.xlen(queue.stream_name(Priority.NORMAL))
    assert stream_length == 2
    assert event.status == "published"


@pytest.mark.asyncio
async def test_outbox_reclaims_expired_publishing_claim_after_publisher_crash(
    redis_client: fakeredis.aioredis.FakeRedis,
) -> None:
    database = _FakeDatabase()
    event = OutboxEvent(
        id=uuid4(),
        tenant_id=uuid4(),
        event_type="job.queued",
        aggregate_id=uuid4(),
        payload={"task_type": "work"},
        status="publishing",
        attempts=1,
        locked_at=datetime.now(UTC) - timedelta(minutes=1),
        available_at=datetime.now(UTC),
        created_at=datetime.now(UTC),
    )
    database.events.append(event)
    queue = RedisStreamQueue(redis_client)
    publisher = OutboxPublisher(
        _session_factory(database),
        queue,
        claim_timeout_seconds=30,
    )

    assert await publisher.publish_once() == 1
    assert event.status == "published"
    assert event.attempts == 2
    assert await redis_client.xlen(queue.stream_name(Priority.NORMAL)) == 1
