import asyncio
import hashlib
import hmac
import json
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import fakeredis.aioredis
import httpx
import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy import event, select, update
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.ext.compiler import compiles

from taskflow.api.auth import hash_api_key
from taskflow.api.dependencies import get_redis
from taskflow.db.base import Base
from taskflow.db.models import (
    ApiKey,
    Job,
    JobAttempt,
    OutboxEvent,
    Tenant,
    WebhookDelivery,
    WebhookDeliveryAttempt,
    WebhookEndpoint,
)
from taskflow.db.session import get_session
from taskflow.main import app
from taskflow.outbox import OutboxPublisher
from taskflow.queue import Priority, RedisStreamQueue
from taskflow.webhooks.delivery import WebhookDeliveryService
from taskflow.workers import TaskContext, TaskRegistry, Worker, WorkerConfig
from taskflow.workers.jobs import DurableJobStore


@compiles(JSONB, "sqlite")
def compile_postgresql_jsonb_for_sqlite(type_: JSONB, compiler: Any, **kw: Any) -> str:
    return "JSON"


@dataclass(slots=True)
class ApiContext:
    client: AsyncClient
    sessions: async_sessionmaker[AsyncSession]
    redis: fakeredis.aioredis.FakeRedis
    tenant_a: UUID
    tenant_b: UUID
    admin_key: str
    operator_key: str
    viewer_key: str
    tenant_b_key: str


@pytest_asyncio.fixture
async def api_context() -> AsyncIterator[ApiContext]:
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")

    def register_jsonb_exists(connection: Any, _: Any) -> None:
        connection.run_async(
            lambda raw_connection: raw_connection.create_function(
                "jsonb_exists",
                2,
                lambda document, event_type: int(
                    event_type in json.loads(document or "[]")
                ),
            )
        )

    event.listen(engine.sync_engine, "connect", register_jsonb_exists)
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    tenant_a, tenant_b = uuid4(), uuid4()
    keys = {
        "admin": "tf_live_admin_test_key",
        "operator": "tf_live_operator_test_key",
        "viewer": "tf_live_viewer_test_key",
        "tenant_b": "tf_live_tenant_b_test_key",
    }
    async with sessions() as session, session.begin():
        session.add_all(
            [
                Tenant(id=tenant_a, slug=f"tenant-{tenant_a}", name="Tenant A"),
                Tenant(id=tenant_b, slug=f"tenant-{tenant_b}", name="Tenant B"),
            ]
        )
        session.add_all(
            [
                ApiKey(
                    tenant_id=tenant_a,
                    key_hash=hash_api_key(keys["admin"]),
                    label="admin",
                    role="admin",
                ),
                ApiKey(
                    tenant_id=tenant_a,
                    key_hash=hash_api_key(keys["operator"]),
                    label="operator",
                    role="operator",
                ),
                ApiKey(
                    tenant_id=tenant_a,
                    key_hash=hash_api_key(keys["viewer"]),
                    label="viewer",
                    role="viewer",
                ),
                ApiKey(
                    tenant_id=tenant_b,
                    key_hash=hash_api_key(keys["tenant_b"]),
                    label="tenant-b",
                    role="admin",
                ),
            ]
        )

    async def override_session() -> AsyncIterator[AsyncSession]:
        async with sessions() as session:
            yield session

    async def override_redis() -> AsyncIterator[fakeredis.aioredis.FakeRedis]:
        yield redis

    app.dependency_overrides[get_session] = override_session
    app.dependency_overrides[get_redis] = override_redis
    client = AsyncClient(transport=ASGITransport(app=app), base_url="http://test")
    try:
        yield ApiContext(
            client=client,
            sessions=sessions,
            redis=redis,
            tenant_a=tenant_a,
            tenant_b=tenant_b,
            admin_key=keys["admin"],
            operator_key=keys["operator"],
            viewer_key=keys["viewer"],
            tenant_b_key=keys["tenant_b"],
        )
    finally:
        await client.aclose()
        app.dependency_overrides.clear()
        await redis.aclose()
        await engine.dispose()


def _headers(api_key: str) -> dict[str, str]:
    return {"X-API-Key": api_key}


@pytest.mark.asyncio
async def test_job_api_scopes_data_and_mutations_to_authenticated_tenant(
    api_context: ApiContext,
) -> None:
    client = api_context.client
    created = await client.post(
        "/api/v1/jobs",
        headers=_headers(api_context.operator_key),
        json={
            "queue_name": "email",
            "payload": {"task_type": "send_email", "recipient": "a@example.test"},
            "priority": "high",
            "idempotency_key": "request-1",
        },
    )
    assert created.status_code == 202, created.text
    job = created.json()
    cancelled_job = await client.post(
        "/api/v1/jobs",
        headers=_headers(api_context.operator_key),
        json={"payload": {"task_type": "send_email"}},
    )
    cancelled = await client.post(
        f"/api/v1/jobs/{cancelled_job.json()['id']}/cancel",
        headers=_headers(api_context.operator_key),
    )

    own_job = await client.get(
        f"/api/v1/jobs/{job['id']}", headers=_headers(api_context.operator_key)
    )
    repeated = await client.post(
        "/api/v1/jobs",
        headers=_headers(api_context.operator_key),
        json={
            "queue_name": "email",
            "payload": {"task_type": "send_email", "recipient": "a@example.test"},
            "priority": "high",
            "idempotency_key": "request-1",
        },
    )
    page = await client.get(
        "/api/v1/jobs?status=queued&limit=1&offset=0",
        headers=_headers(api_context.operator_key),
    )
    other_job = await client.get(
        f"/api/v1/jobs/{job['id']}", headers=_headers(api_context.tenant_b_key)
    )
    other_list = await client.get("/api/v1/jobs", headers=_headers(api_context.tenant_b_key))
    other_cancel = await client.post(
        f"/api/v1/jobs/{job['id']}/cancel",
        headers=_headers(api_context.tenant_b_key),
    )

    assert own_job.status_code == 200
    assert own_job.json()["id"] == job["id"]
    assert cancelled.status_code == 200
    assert cancelled.json() == {"status": "cancelled"}
    assert repeated.json()["id"] == job["id"]
    assert page.json()["total"] == 1
    assert len(page.json()["items"]) == 1
    assert other_job.status_code == 404
    assert other_list.json()["total"] == 0
    assert other_cancel.status_code == 404

    async with api_context.sessions() as session:
        stored_job = await session.get(Job, UUID(job["id"]))
        event = await session.scalar(
            select(OutboxEvent).where(OutboxEvent.aggregate_id == UUID(job["id"]))
        )
    assert stored_job is not None
    assert stored_job.tenant_id == api_context.tenant_a
    assert event is not None
    assert event.tenant_id == api_context.tenant_a


@pytest.mark.asyncio
async def test_role_validation_pagination_and_request_validation(
    api_context: ApiContext,
) -> None:
    forbidden = await api_context.client.post(
        "/api/v1/jobs",
        headers=_headers(api_context.viewer_key),
        json={"payload": {"task_type": "work"}},
    )
    bad_payload = await api_context.client.post(
        "/api/v1/jobs",
        headers=_headers(api_context.operator_key),
        json={"payload": {"value": "missing task type"}},
    )
    extra_field = await api_context.client.post(
        "/api/v1/jobs",
        headers=_headers(api_context.operator_key),
        json={"payload": {"task_type": "work"}, "unexpected": True},
    )
    invalid_page = await api_context.client.get(
        "/api/v1/jobs?limit=101", headers=_headers(api_context.viewer_key)
    )
    unsafe_webhook = await api_context.client.post(
        "/api/v1/webhooks",
        headers=_headers(api_context.admin_key),
        json={"url": "http://127.0.0.1/hook", "secret_ref": "WEBHOOK_KEY"},
    )

    assert forbidden.status_code == 403
    assert bad_payload.status_code == 422
    assert extra_field.status_code == 422
    assert invalid_page.status_code == 422
    assert unsafe_webhook.status_code == 422


@pytest.mark.asyncio
async def test_api_key_creation_stores_only_hash_and_key_is_usable(
    api_context: ApiContext,
) -> None:
    response = await api_context.client.post(
        "/api/v1/api-keys",
        headers=_headers(api_context.admin_key),
        json={"label": "automation", "role": "operator"},
    )
    assert response.status_code == 201
    created = response.json()
    raw_key = created["api_key"]

    async with api_context.sessions() as session:
        key = await session.get(ApiKey, UUID(created["id"]))
    assert key is not None
    assert key.key_hash == hashlib.sha256(raw_key.encode()).hexdigest()
    assert raw_key not in key.key_hash

    listed = await api_context.client.get(
        "/api/v1/api-keys", headers=_headers(api_context.admin_key)
    )
    assert listed.status_code == 200
    assert all("key_hash" not in item for item in listed.json())
    usable = await api_context.client.get("/api/v1/jobs", headers=_headers(raw_key))
    assert usable.status_code == 200


@pytest.mark.asyncio
async def test_expired_and_revoked_api_keys_are_rejected(api_context: ApiContext) -> None:
    expired_key = "tf_live_expired_test_key"
    async with api_context.sessions() as session, session.begin():
        session.add(
            ApiKey(
                tenant_id=api_context.tenant_a,
                key_hash=hash_api_key(expired_key),
                label="expired",
                role="viewer",
                expires_at=datetime.now(UTC) - timedelta(minutes=1),
            )
        )

    expired = await api_context.client.get("/api/v1/jobs", headers=_headers(expired_key))
    keys_response = await api_context.client.get(
        "/api/v1/api-keys", headers=_headers(api_context.admin_key)
    )
    viewer_key_id = next(
        key["id"] for key in keys_response.json()["items"] if key["label"] == "viewer"
    )
    revoke = await api_context.client.post(
        f"/api/v1/api-keys/{viewer_key_id}/revoke",
        headers=_headers(api_context.admin_key),
    )
    revoked = await api_context.client.get("/api/v1/jobs", headers=_headers(api_context.viewer_key))
    assert expired.status_code == 401
    assert revoke.status_code == 200
    assert revoked.status_code == 401


@pytest.mark.asyncio
async def test_rate_limit_is_applied_per_tenant(
    api_context: ApiContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("taskflow.api.dependencies.settings.api_rate_limit_per_minute", 1)

    first = await api_context.client.get("/api/v1/jobs", headers=_headers(api_context.viewer_key))
    second = await api_context.client.get("/api/v1/jobs", headers=_headers(api_context.viewer_key))

    assert first.status_code == 200
    assert second.status_code == 429
    assert second.headers["Retry-After"]
    other_tenant = await api_context.client.get(
        "/api/v1/jobs", headers=_headers(api_context.tenant_b_key)
    )
    assert other_tenant.status_code == 200


@pytest.mark.asyncio
async def test_schedule_and_webhook_lists_are_tenant_scoped(api_context: ApiContext) -> None:
    schedule = await api_context.client.post(
        "/api/v1/scheduler/schedules",
        headers=_headers(api_context.operator_key),
        json={
            "name": "hourly",
            "cron_expression": "0 * * * *",
            "timezone": "UTC",
            "payload": {"task_type": "report"},
        },
    )
    assert schedule.status_code == 201
    foreign_cancel = await api_context.client.delete(
        f"/api/v1/scheduler/schedules/{schedule.json()['id']}",
        headers=_headers(api_context.tenant_b_key),
    )
    tenant_b_schedules = await api_context.client.get(
        "/api/v1/scheduler/schedules", headers=_headers(api_context.tenant_b_key)
    )
    endpoint = await api_context.client.post(
        "/api/v1/webhooks",
        headers=_headers(api_context.admin_key),
        json={
            "url": "https://hooks.example.test/taskflow",
            "secret_ref": "TASKFLOW_HOOK_SECRET",
            "event_types": ["job.queued"],
        },
    )
    tenant_b_endpoints = await api_context.client.get(
        "/api/v1/webhooks", headers=_headers(api_context.tenant_b_key)
    )

    assert foreign_cancel.status_code == 404
    assert tenant_b_schedules.json()["total"] == 0
    assert endpoint.status_code == 201
    assert "secret_ref" not in endpoint.json()
    assert tenant_b_endpoints.json()["total"] == 0


@pytest.mark.asyncio
async def test_queue_worker_dlq_and_metrics_surfaces_are_tenant_scoped(
    api_context: ApiContext,
) -> None:
    failed_id, running_id = uuid4(), uuid4()
    async with api_context.sessions() as session, session.begin():
        session.add_all(
            [
                Job(
                    id=failed_id,
                    tenant_id=api_context.tenant_a,
                    queue_name="email",
                    status="failed",
                    priority=1,
                    payload={"task_type": "send_email", "priority": "normal"},
                    available_at=datetime.now(UTC),
                ),
                Job(
                    id=running_id,
                    tenant_id=api_context.tenant_a,
                    queue_name="email",
                    status="running",
                    priority=1,
                    payload={"task_type": "send_email", "priority": "normal"},
                    available_at=datetime.now(UTC),
                    locked_by="worker-a",
                    locked_at=datetime.now(UTC),
                ),
            ]
        )

    client = api_context.client
    own_queues = await client.get("/api/v1/queues", headers=_headers(api_context.viewer_key))
    other_queues = await client.get("/api/v1/queues", headers=_headers(api_context.tenant_b_key))
    own_workers = await client.get("/api/v1/workers", headers=_headers(api_context.viewer_key))
    own_dlq = await client.get("/api/v1/dlq", headers=_headers(api_context.viewer_key))
    own_replay = await client.post(
        f"/api/v1/dlq/{failed_id}/replay",
        headers=_headers(api_context.operator_key),
    )
    foreign_replay = await client.post(
        f"/api/v1/dlq/{failed_id}/replay",
        headers=_headers(api_context.tenant_b_key),
    )
    metric_response = await client.get("/api/v1/metrics", headers=_headers(api_context.viewer_key))

    assert own_queues.json()["items"] == [
        {"name": "email", "jobs_by_status": {"failed": 1, "running": 1}}
    ]
    assert other_queues.json()["total"] == 0
    assert own_workers.json()["items"][0]["worker_id"] == "worker-a"
    assert own_workers.json()["items"][0]["active_jobs"] == 1
    assert own_dlq.json()["total"] == 1
    assert own_replay.status_code == 202
    assert own_replay.json()["id"] != str(failed_id)
    assert foreign_replay.status_code == 404
    assert metric_response.status_code == 200
    assert "text/plain" in metric_response.headers["content-type"]


class _Resolver:
    def __init__(self, secret: bytes) -> None:
        self.secret = secret

    async def resolve(self, secret_ref: str) -> bytes:
        assert secret_ref == "signing-key"
        return self.secret


@pytest.mark.asyncio
async def test_webhook_delivery_signs_payload_and_persists_retry_history(
    api_context: ApiContext,
) -> None:
    secret = b"s" * 32
    tenant_id = api_context.tenant_a
    async with api_context.sessions() as session, session.begin():
        endpoint = WebhookEndpoint(
            tenant_id=tenant_id,
            url="https://hooks.example.test/taskflow",
            secret_ref="signing-key",
            event_types=["job.queued"],
            enabled=True,
            created_at=datetime.now(UTC) - timedelta(minutes=1),
        )
        event = OutboxEvent(
            tenant_id=tenant_id,
            event_type="job.queued",
            aggregate_id=uuid4(),
            payload={"task_type": "send_email", "priority": "normal"},
            status="published",
            attempts=1,
            created_at=datetime.now(UTC),
        )
        ignored_event = OutboxEvent(
            tenant_id=tenant_id,
            event_type="task.ignored",
            aggregate_id=uuid4(),
            payload={"task_type": "unused"},
            status="published",
            attempts=1,
            created_at=datetime.now(UTC),
        )
        session.add_all([endpoint, event, ignored_event])
        await session.flush()
        endpoint_id = endpoint.id

    responses = [503, 204]
    received: list[httpx.Request] = []

    async def send(request: httpx.Request) -> httpx.Response:
        received.append(request)
        return httpx.Response(responses.pop(0))

    request_client = httpx.AsyncClient(transport=httpx.MockTransport(send))
    service = WebhookDeliveryService(
        api_context.sessions,
        _Resolver(secret),
        base_retry_seconds=0.01,
        max_retry_seconds=0.01,
        request_timeout_seconds=1,
    )
    try:
        assert await service.run_once(request_client) == 1
        async with api_context.sessions() as session, session.begin():
            await session.execute(
                update(WebhookDelivery).values(
                    next_attempt_at=datetime.now(UTC) - timedelta(seconds=1)
                )
            )
        assert await service.run_once(request_client) == 1
    finally:
        await request_client.aclose()

    first = received[0]
    expected_signature = hmac.new(secret, first.content, hashlib.sha256).hexdigest()
    assert first.headers["X-TaskFlow-Signature"] == f"sha256={expected_signature}"
    assert json.loads(first.content)["type"] == "job.queued"
    async with api_context.sessions() as session:
        delivery = await session.scalar(
            select(WebhookDelivery).where(WebhookDelivery.event_id == event.id)
        )
        assert delivery is not None
        attempts = list(
            await session.scalars(
                select(WebhookDeliveryAttempt).where(
                    WebhookDeliveryAttempt.delivery_id == delivery.id
                )
            )
        )
        ignored_delivery = await session.scalar(
            select(WebhookDelivery).where(WebhookDelivery.event_id == ignored_event.id)
        )
    assert delivery is not None
    assert delivery.status == "delivered"
    assert delivery.attempt_count == 2
    assert len(attempts) == 2
    assert attempts[0].response_status == 503
    assert attempts[1].response_status == 204
    assert ignored_delivery is None
    tenant_a_history = await api_context.client.get(
        f"/api/v1/webhooks/{endpoint_id}/deliveries",
        headers=_headers(api_context.admin_key),
    )
    tenant_b_history = await api_context.client.get(
        f"/api/v1/webhooks/{endpoint_id}/deliveries",
        headers=_headers(api_context.tenant_b_key),
    )
    assert tenant_a_history.status_code == 200
    assert tenant_a_history.json()["total"] == 2
    assert tenant_b_history.json()["total"] == 0


@pytest.mark.asyncio
async def test_expired_final_webhook_claim_fails_without_exceeding_attempt_limit(
    api_context: ApiContext,
) -> None:
    async with api_context.sessions() as session, session.begin():
        endpoint = WebhookEndpoint(
            tenant_id=api_context.tenant_a,
            url="https://hooks.example.test/taskflow",
            secret_ref="signing-key",
            event_types=[],
            enabled=True,
        )
        event = OutboxEvent(
            tenant_id=api_context.tenant_a,
            event_type="job.queued",
            aggregate_id=uuid4(),
            payload={"task_type": "work"},
            status="published",
            attempts=1,
        )
        session.add_all([endpoint, event])
        await session.flush()
        delivery = WebhookDelivery(
            endpoint_id=endpoint.id,
            event_id=event.id,
            status="delivering",
            attempt_count=1,
            locked_at=datetime.now(UTC) - timedelta(minutes=5),
            next_attempt_at=datetime.now(UTC),
        )
        session.add(delivery)
        await session.flush()
        delivery_id = delivery.id

    async def unexpected_request(request: httpx.Request) -> httpx.Response:
        raise AssertionError(f"Expired final claim must not send a new request to {request.url}")

    request_client = httpx.AsyncClient(transport=httpx.MockTransport(unexpected_request))
    service = WebhookDeliveryService(
        api_context.sessions,
        _Resolver(b"s" * 32),
        max_attempts=1,
        claim_timeout_seconds=1,
    )
    try:
        assert await service.run_once(request_client) == 0
    finally:
        await request_client.aclose()

    async with api_context.sessions() as session:
        stored_delivery = await session.get(WebhookDelivery, delivery_id)
        attempts = list(
            await session.scalars(
                select(WebhookDeliveryAttempt).where(
                    WebhookDeliveryAttempt.delivery_id == delivery_id
                )
            )
        )
    assert stored_delivery is not None
    assert stored_delivery.status == "failed"
    assert stored_delivery.attempt_count == 1
    assert len(attempts) == 1
    assert attempts[0].response_status is None


@pytest.mark.asyncio
async def test_end_to_end_job_submission_outbox_worker_completion(
    api_context: ApiContext,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    response = await api_context.client.post(
        "/api/v1/jobs",
        headers=_headers(api_context.operator_key),
        json={
            "queue_name": "default",
            "payload": {"task_type": "integration_work"},
            "idempotency_key": f"e2e-{uuid4()}",
        },
    )
    assert response.status_code == 202, response.text
    job_id = response.json()["id"]

    queue = RedisStreamQueue(api_context.redis)
    assert await OutboxPublisher(api_context.sessions, queue).publish_once() == 1

    class SQLiteDateTime:
        @staticmethod
        def now(tz: Any = None) -> datetime:
            value = datetime.now(tz)
            return value.replace(tzinfo=None) if tz is not None else value

    # SQLite drops timezone metadata on retrieval; normalize the worker clock for this test only.
    monkeypatch.setattr("taskflow.workers.jobs.datetime", SQLiteDateTime)

    executed = asyncio.Event()
    registry = TaskRegistry()

    async def handler(_context: TaskContext, payload: dict[str, Any]) -> None:
        assert payload["task_type"] == "integration_work"
        executed.set()

    registry.register("integration_work", handler)
    worker = Worker(
        queue,
        registry,
        WorkerConfig(
            concurrency=1,
            poll_interval_seconds=0.005,
            heartbeat_interval_seconds=0.01,
            heartbeat_ttl_seconds=0.05,
            execution_lease_seconds=0.1,
            lease_renew_interval_seconds=0.02,
            execution_timeout_seconds=0.2,
            stale_worker_timeout_seconds=0.5,
            recovery_idle_seconds=0.01,
            recovery_check_interval_seconds=0.01,
        ),
        job_store=DurableJobStore(api_context.sessions, stale_after_seconds=0.5),
    )
    worker_task = asyncio.create_task(worker.run())
    try:
        await asyncio.wait_for(executed.wait(), timeout=2)
    finally:
        worker.request_stop()
        await asyncio.wait_for(worker_task, timeout=2)

    persisted = await api_context.client.get(
        f"/api/v1/jobs/{job_id}",
        headers=_headers(api_context.viewer_key),
    )
    assert persisted.status_code == 200
    assert persisted.json()["status"] == "succeeded"
    async with api_context.sessions() as session:
        attempts = list(
            await session.scalars(
                select(JobAttempt).where(JobAttempt.job_id == UUID(job_id))
            )
        )
    assert len(attempts) == 1
    assert attempts[0].status == "succeeded"
    assert await queue.pending(Priority.NORMAL) == []
