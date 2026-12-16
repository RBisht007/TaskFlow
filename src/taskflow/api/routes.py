"""Tenant-scoped REST endpoints for TaskFlow API v1."""

from datetime import UTC, datetime
from typing import Annotated, Any
from uuid import UUID, uuid4

from fastapi import APIRouter, Depends, HTTPException, Query, Response, status
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from redis.asyncio import Redis
from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from taskflow.api.auth import Principal, issue_api_key
from taskflow.api.dependencies import (
    SessionDependency,
    current_principal,
    enforce_rate_limit,
    get_redis,
    require_roles,
)
from taskflow.api.schemas import (
    ApiKeyCreate,
    ApiKeyRead,
    JobCreate,
    JobRead,
    ScheduleCreate,
    ScheduleRead,
    WebhookEndpointCreate,
    WebhookEndpointRead,
)
from taskflow.db.models import (
    ApiKey,
    Job,
    JobAttempt,
    OutboxEvent,
    Schedule,
    WebhookDelivery,
    WebhookDeliveryAttempt,
    WebhookEndpoint,
)
from taskflow.metrics import jobs_submitted_total
from taskflow.queue import PRIORITY_LEVELS, RedisStreamQueue
from taskflow.scheduler import TaskScheduler

PRIORITY_FROM_LEVEL = {level: priority for priority, level in PRIORITY_LEVELS.items()}

public_router = APIRouter()
router = APIRouter(
    prefix="/api/v1",
    dependencies=[Depends(enforce_rate_limit)],
)


def _job_read(job: Job) -> JobRead:
    try:
        priority = PRIORITY_FROM_LEVEL[job.priority]
    except KeyError as error:
        raise RuntimeError(f"Job {job.id} has unsupported priority {job.priority}") from error
    return JobRead(
        id=job.id,
        queue_name=job.queue_name,
        status=job.status,
        priority=priority,
        payload=dict(job.payload),
        result=job.result,
        available_at=job.available_at,
        created_at=job.created_at,
        updated_at=job.updated_at,
    )


def _schedule_read(schedule: Schedule) -> ScheduleRead:
    return ScheduleRead(
        id=schedule.id,
        name=schedule.name,
        queue_name=schedule.queue_name,
        cron_expression=schedule.cron_expression,
        timezone=schedule.timezone,
        payload=dict(schedule.payload),
        enabled=schedule.enabled,
        next_run_at=schedule.next_run_at,
        last_run_at=schedule.last_run_at,
        created_at=schedule.created_at,
    )


def _page(items: list[Any], total: int, limit: int, offset: int) -> dict[str, Any]:
    return {"items": items, "total": total, "limit": limit, "offset": offset}


@router.post("/jobs", response_model=JobRead, status_code=status.HTTP_202_ACCEPTED)
async def create_job(
    body: JobCreate,
    session: SessionDependency,
    principal: Annotated[Principal, Depends(require_roles("admin", "operator"))],
) -> JobRead:
    payload = {**body.payload, "priority": body.priority.value}
    try:
        async with session.begin():
            if body.idempotency_key is not None:
                existing = await session.scalar(
                    select(Job).where(
                        Job.tenant_id == principal.tenant_id,
                        Job.idempotency_key == body.idempotency_key,
                    )
                )
                if existing is not None:
                    if (
                        existing.queue_name != body.queue_name
                        or existing.payload != payload
                        or existing.priority != PRIORITY_LEVELS[body.priority]
                    ):
                        raise HTTPException(
                            status_code=status.HTTP_409_CONFLICT,
                            detail="Idempotency key was already used for a different request",
                        )
                    return _job_read(existing)

            job = Job(
                id=uuid4(),
                tenant_id=principal.tenant_id,
                queue_name=body.queue_name,
                status="queued",
                priority=PRIORITY_LEVELS[body.priority],
                payload=payload,
                idempotency_key=body.idempotency_key,
                available_at=datetime.now(UTC),
            )
            session.add(job)
            session.add(
                OutboxEvent(
                    id=uuid4(),
                    tenant_id=principal.tenant_id,
                    event_type="job.queued",
                    aggregate_id=job.id,
                    payload=payload,
                    status="pending",
                    attempts=0,
                    available_at=job.available_at,
                )
            )
            await session.flush()
    except IntegrityError as error:
        if body.idempotency_key is None:
            raise
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Idempotency key is already in use",
        ) from error
    jobs_submitted_total.inc()
    return _job_read(job)


@router.get("/jobs")
async def list_jobs(
    session: SessionDependency,
    principal: Annotated[Principal, Depends(current_principal)],
    limit: int = Query(50, ge=1, le=100),
    offset: int = Query(0, ge=0, le=1_000_000),
    queue_name: str | None = Query(None, min_length=1, max_length=100),
    job_status: str | None = Query(
        None,
        alias="status",
        pattern="^(queued|running|succeeded|failed|cancelled)$",
    ),
) -> dict[str, Any]:
    conditions = [Job.tenant_id == principal.tenant_id]
    if queue_name is not None:
        conditions.append(Job.queue_name == queue_name)
    if job_status is not None:
        conditions.append(Job.status == job_status)
    total = await session.scalar(select(func.count()).select_from(Job).where(*conditions))
    jobs = list(
        await session.scalars(
            select(Job)
            .where(*conditions)
            .order_by(Job.created_at.desc(), Job.id)
            .limit(limit)
            .offset(offset)
        )
    )
    return _page([_job_read(job) for job in jobs], int(total or 0), limit, offset)


@router.get("/jobs/{job_id}", response_model=JobRead)
async def get_job(
    job_id: UUID,
    session: SessionDependency,
    principal: Annotated[Principal, Depends(current_principal)],
) -> JobRead:
    job = await session.scalar(
        select(Job).where(Job.id == job_id, Job.tenant_id == principal.tenant_id)
    )
    if job is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Job not found")
    return _job_read(job)


@router.get("/jobs/{job_id}/attempts")
async def list_job_attempts(
    job_id: UUID,
    session: SessionDependency,
    principal: Annotated[Principal, Depends(current_principal)],
    limit: int = Query(50, ge=1, le=100),
    offset: int = Query(0, ge=0, le=1_000_000),
) -> dict[str, Any]:
    owned_job = select(Job.id).where(Job.id == job_id, Job.tenant_id == principal.tenant_id)
    total = await session.scalar(
        select(func.count()).select_from(JobAttempt).where(JobAttempt.job_id.in_(owned_job))
    )
    attempts = list(
        await session.scalars(
            select(JobAttempt)
            .where(JobAttempt.job_id.in_(owned_job))
            .order_by(JobAttempt.started_at.desc(), JobAttempt.id)
            .limit(limit)
            .offset(offset)
        )
    )
    return _page(
        [
            {
                "id": attempt.id,
                "attempt_number": attempt.attempt_number,
                "status": attempt.status,
                "worker_id": attempt.worker_id,
                "started_at": attempt.started_at,
                "finished_at": attempt.finished_at,
                "error_message": attempt.error_message,
                "result": attempt.result,
            }
            for attempt in attempts
        ],
        int(total or 0),
        limit,
        offset,
    )


@router.post("/jobs/{job_id}/cancel")
async def cancel_job(
    job_id: UUID,
    session: SessionDependency,
    principal: Annotated[Principal, Depends(require_roles("admin", "operator"))],
    redis: Annotated[Redis, Depends(get_redis)],
) -> dict[str, str]:
    async with session.begin():
        job = await session.scalar(
            select(Job)
            .where(Job.id == job_id, Job.tenant_id == principal.tenant_id)
            .with_for_update()
        )
        if job is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Job not found")
        if job.status != "queued":
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Only queued jobs can be cancelled",
            )
        job.status = "cancelled"
        job.updated_at = datetime.now(UTC)
        await session.execute(
            update(OutboxEvent)
            .where(
                OutboxEvent.aggregate_id == job.id,
                OutboxEvent.tenant_id == principal.tenant_id,
                OutboxEvent.event_type == "job.queued",
                OutboxEvent.status == "pending",
            )
            .values(status="failed", last_error="Job was cancelled before dispatch")
        )
        queue_name = job.queue_name
    scheduler = TaskScheduler(redis, RedisStreamQueue(redis, queue_name), _session_factory(session))
    await redis.zrem(scheduler.job_schedule_key, str(job_id))
    return {"status": "cancelled"}


def _session_factory(session: AsyncSession) -> async_sessionmaker[AsyncSession]:
    """Provide the configured factory for scheduler helpers using this API session's bind."""
    bind = session.bind
    if not isinstance(bind, AsyncEngine):
        raise RuntimeError("API session is not bound to an asynchronous engine")
    return async_sessionmaker(bind, expire_on_commit=False)


@router.get("/queues")
async def list_queues(
    session: SessionDependency,
    principal: Annotated[Principal, Depends(current_principal)],
    limit: int = Query(50, ge=1, le=100),
    offset: int = Query(0, ge=0, le=1_000_000),
) -> dict[str, Any]:
    name_query = (
        select(Job.queue_name)
        .where(Job.tenant_id == principal.tenant_id)
        .group_by(Job.queue_name)
        .order_by(Job.queue_name)
    )
    total = await session.scalar(select(func.count()).select_from(name_query.subquery()))
    names = list(await session.scalars(name_query.limit(limit).offset(offset)))
    if not names:
        return _page([], int(total or 0), limit, offset)
    rows = (
        await session.execute(
            select(Job.queue_name, Job.status, func.count())
            .where(Job.tenant_id == principal.tenant_id, Job.queue_name.in_(names))
            .group_by(Job.queue_name, Job.status)
            .order_by(Job.queue_name, Job.status)
        )
    ).all()
    queue_stats: dict[str, dict[str, int]] = {}
    for queue_name, job_status, count in rows:
        queue_stats.setdefault(queue_name, {})[job_status] = int(count)
    items = [
        {"name": name, "jobs_by_status": counts} for name, counts in sorted(queue_stats.items())
    ]
    return _page(items, int(total or 0), limit, offset)


@router.get("/queues/{queue_name}")
async def get_queue(
    queue_name: str,
    session: SessionDependency,
    principal: Annotated[Principal, Depends(current_principal)],
) -> dict[str, Any]:
    rows = (
        await session.execute(
            select(Job.status, func.count())
            .where(Job.tenant_id == principal.tenant_id, Job.queue_name == queue_name)
            .group_by(Job.status)
        )
    ).all()
    if not rows:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Queue not found")
    return {"name": queue_name, "jobs_by_status": {name: int(count) for name, count in rows}}


@router.get("/workers")
async def list_workers(
    session: SessionDependency,
    principal: Annotated[Principal, Depends(current_principal)],
    limit: int = Query(50, ge=1, le=100),
    offset: int = Query(0, ge=0, le=1_000_000),
) -> dict[str, Any]:
    worker_query = (
        select(Job.locked_by)
        .where(
            Job.tenant_id == principal.tenant_id,
            Job.status == "running",
            Job.locked_by.is_not(None),
        )
        .group_by(Job.locked_by)
        .subquery()
    )
    total = await session.scalar(select(func.count()).select_from(worker_query))
    rows = (
        await session.execute(
            select(Job.locked_by, func.min(Job.locked_at), func.count())
            .where(
                Job.tenant_id == principal.tenant_id,
                Job.status == "running",
                Job.locked_by.is_not(None),
            )
            .group_by(Job.locked_by)
            .order_by(Job.locked_by)
            .limit(limit)
            .offset(offset)
        )
    ).all()
    items = [
        {"worker_id": worker_id, "first_job_locked_at": locked_at, "active_jobs": int(count)}
        for worker_id, locked_at, count in rows
    ]
    return _page(items, int(total or 0), limit, offset)


@router.get("/scheduler/schedules")
async def list_schedules(
    session: SessionDependency,
    principal: Annotated[Principal, Depends(current_principal)],
    limit: int = Query(50, ge=1, le=100),
    offset: int = Query(0, ge=0, le=1_000_000),
) -> dict[str, Any]:
    conditions = [Schedule.tenant_id == principal.tenant_id]
    total = await session.scalar(select(func.count()).select_from(Schedule).where(*conditions))
    schedules = list(
        await session.scalars(
            select(Schedule)
            .where(*conditions)
            .order_by(Schedule.created_at.desc(), Schedule.id)
            .limit(limit)
            .offset(offset)
        )
    )
    return _page(
        [_schedule_read(schedule) for schedule in schedules], int(total or 0), limit, offset
    )


@router.post("/scheduler/schedules", response_model=ScheduleRead, status_code=201)
async def create_schedule(
    body: ScheduleCreate,
    session: SessionDependency,
    principal: Annotated[Principal, Depends(require_roles("admin", "operator"))],
    redis: Annotated[Redis, Depends(get_redis)],
) -> ScheduleRead:
    queue = RedisStreamQueue(redis, body.queue_name)
    scheduler = TaskScheduler(redis, queue, _session_factory(session))
    try:
        schedule_id = await scheduler.create_schedule(
            principal.tenant_id,
            body.name,
            body.cron_expression,
            body.timezone,
            dict(body.payload),
            queue_name=body.queue_name,
        )
    except ValueError as error:
        raise HTTPException(status_code=422, detail=str(error)) from error
    schedule = await session.scalar(
        select(Schedule).where(
            Schedule.id == schedule_id, Schedule.tenant_id == principal.tenant_id
        )
    )
    if schedule is None:
        raise RuntimeError("Created schedule could not be loaded")
    return _schedule_read(schedule)


@router.delete("/scheduler/schedules/{schedule_id}")
async def cancel_schedule(
    schedule_id: UUID,
    session: SessionDependency,
    principal: Annotated[Principal, Depends(require_roles("admin", "operator"))],
    redis: Annotated[Redis, Depends(get_redis)],
) -> dict[str, str]:
    async with session.begin():
        schedule = await session.scalar(
            select(Schedule)
            .where(
                Schedule.id == schedule_id,
                Schedule.tenant_id == principal.tenant_id,
                Schedule.enabled.is_(True),
            )
            .with_for_update()
        )
        if schedule is None:
            raise HTTPException(status_code=404, detail="Enabled schedule not found")
        schedule.enabled = False
        schedule.updated_at = datetime.now(UTC)
        queue_name = schedule.queue_name
    scheduler = TaskScheduler(redis, RedisStreamQueue(redis, queue_name), _session_factory(session))
    await redis.zrem(scheduler.cron_schedule_key, str(schedule_id))
    return {"status": "cancelled"}


@router.get("/dlq")
async def list_dead_letters(
    session: SessionDependency,
    principal: Annotated[Principal, Depends(current_principal)],
    limit: int = Query(50, ge=1, le=100),
    offset: int = Query(0, ge=0, le=1_000_000),
) -> dict[str, Any]:
    conditions = [Job.tenant_id == principal.tenant_id, Job.status == "failed"]
    total = await session.scalar(select(func.count()).select_from(Job).where(*conditions))
    jobs = list(
        await session.scalars(
            select(Job)
            .where(*conditions)
            .order_by(Job.updated_at.desc(), Job.id)
            .limit(limit)
            .offset(offset)
        )
    )
    return _page([_job_read(job) for job in jobs], int(total or 0), limit, offset)


@router.post("/dlq/{job_id}/replay", response_model=JobRead, status_code=202)
async def replay_dead_letter(
    job_id: UUID,
    session: SessionDependency,
    principal: Annotated[Principal, Depends(require_roles("admin", "operator"))],
) -> JobRead:
    async with session.begin():
        failed_job = await session.scalar(
            select(Job)
            .where(
                Job.id == job_id,
                Job.tenant_id == principal.tenant_id,
                Job.status == "failed",
            )
            .with_for_update()
        )
        if failed_job is None:
            raise HTTPException(status_code=404, detail="Dead-letter job not found")
        replay = Job(
            id=uuid4(),
            tenant_id=principal.tenant_id,
            queue_name=failed_job.queue_name,
            status="queued",
            priority=failed_job.priority,
            payload=dict(failed_job.payload),
            available_at=datetime.now(UTC),
        )
        session.add(replay)
        session.add(
            OutboxEvent(
                id=uuid4(),
                tenant_id=principal.tenant_id,
                event_type="job.queued",
                aggregate_id=replay.id,
                payload=dict(replay.payload),
                status="pending",
                attempts=0,
                available_at=replay.available_at,
            )
        )
        await session.flush()
    return _job_read(replay)


@router.get("/metrics")
async def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@public_router.get("/metrics")
async def public_metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@router.get("/webhooks")
async def list_webhooks(
    session: SessionDependency,
    principal: Annotated[Principal, Depends(current_principal)],
    limit: int = Query(50, ge=1, le=100),
    offset: int = Query(0, ge=0, le=1_000_000),
) -> dict[str, Any]:
    conditions = [WebhookEndpoint.tenant_id == principal.tenant_id]
    total = await session.scalar(
        select(func.count()).select_from(WebhookEndpoint).where(*conditions)
    )
    endpoints = list(
        await session.scalars(
            select(WebhookEndpoint)
            .where(*conditions)
            .order_by(WebhookEndpoint.created_at.desc(), WebhookEndpoint.id)
            .limit(limit)
            .offset(offset)
        )
    )
    items = [
        WebhookEndpointRead(
            id=endpoint.id,
            url=endpoint.url,
            event_types=list(endpoint.event_types),
            enabled=endpoint.enabled,
            created_at=endpoint.created_at,
        )
        for endpoint in endpoints
    ]
    return _page(items, int(total or 0), limit, offset)


@router.post("/webhooks", response_model=WebhookEndpointRead, status_code=201)
async def create_webhook(
    body: WebhookEndpointCreate,
    session: SessionDependency,
    principal: Annotated[Principal, Depends(require_roles("admin"))],
) -> WebhookEndpointRead:
    endpoint = WebhookEndpoint(
        id=uuid4(),
        tenant_id=principal.tenant_id,
        url=str(body.url),
        secret_ref=body.secret_ref,
        event_types=list(body.event_types),
        enabled=True,
    )
    session.add(endpoint)
    await session.flush()
    await session.commit()
    return WebhookEndpointRead(
        id=endpoint.id,
        url=endpoint.url,
        event_types=list(endpoint.event_types),
        enabled=endpoint.enabled,
        created_at=endpoint.created_at,
    )


@router.delete("/webhooks/{endpoint_id}")
async def disable_webhook(
    endpoint_id: UUID,
    session: SessionDependency,
    principal: Annotated[Principal, Depends(require_roles("admin"))],
) -> dict[str, str]:
    result = await session.execute(
        update(WebhookEndpoint)
        .where(
            WebhookEndpoint.id == endpoint_id,
            WebhookEndpoint.tenant_id == principal.tenant_id,
            WebhookEndpoint.enabled.is_(True),
        )
        .values(enabled=False, updated_at=datetime.now(UTC))
        .returning(WebhookEndpoint.id)
    )
    if result.scalar_one_or_none() is None:
        raise HTTPException(status_code=404, detail="Enabled webhook endpoint not found")
    await session.commit()
    return {"status": "disabled"}


@router.get("/webhooks/{endpoint_id}/deliveries")
async def list_webhook_deliveries(
    endpoint_id: UUID,
    session: SessionDependency,
    principal: Annotated[Principal, Depends(current_principal)],
    limit: int = Query(50, ge=1, le=100),
    offset: int = Query(0, ge=0, le=1_000_000),
) -> dict[str, Any]:
    conditions = [
        WebhookEndpoint.id == endpoint_id,
        WebhookEndpoint.tenant_id == principal.tenant_id,
    ]
    delivery_query = (
        select(WebhookDeliveryAttempt)
        .join(WebhookDelivery, WebhookDelivery.id == WebhookDeliveryAttempt.delivery_id)
        .join(WebhookEndpoint, WebhookEndpoint.id == WebhookDelivery.endpoint_id)
        .where(*conditions)
    )
    total = await session.scalar(
        select(func.count())
        .select_from(WebhookDeliveryAttempt)
        .join(WebhookDelivery, WebhookDelivery.id == WebhookDeliveryAttempt.delivery_id)
        .join(WebhookEndpoint, WebhookEndpoint.id == WebhookDelivery.endpoint_id)
        .where(*conditions)
    )
    attempts = list(
        await session.scalars(
            delivery_query.order_by(
                WebhookDeliveryAttempt.attempted_at.desc(), WebhookDeliveryAttempt.id
            )
            .limit(limit)
            .offset(offset)
        )
    )
    return _page(
        [
            {
                "id": attempt.id,
                "delivery_id": attempt.delivery_id,
                "attempted_at": attempt.attempted_at,
                "response_status": attempt.response_status,
                "error": attempt.error,
                "duration_ms": attempt.duration_ms,
            }
            for attempt in attempts
        ],
        int(total or 0),
        limit,
        offset,
    )


@router.get("/api-keys")
async def list_api_keys(
    session: SessionDependency,
    principal: Annotated[Principal, Depends(require_roles("admin"))],
    limit: int = Query(50, ge=1, le=100),
    offset: int = Query(0, ge=0, le=1_000_000),
) -> dict[str, Any]:
    conditions = [ApiKey.tenant_id == principal.tenant_id, ApiKey.revoked_at.is_(None)]
    total = await session.scalar(select(func.count()).select_from(ApiKey).where(*conditions))
    keys = list(
        await session.scalars(
            select(ApiKey)
            .where(*conditions)
            .order_by(ApiKey.created_at.desc(), ApiKey.id)
            .limit(limit)
            .offset(offset)
        )
    )
    items = [
        ApiKeyRead(
            id=key.id,
            label=key.label,
            role=key.role,
            expires_at=key.expires_at,
            created_at=key.created_at,
        )
        for key in keys
    ]
    return _page(items, int(total or 0), limit, offset)


@router.post("/api-keys", status_code=201)
async def create_api_key(
    body: ApiKeyCreate,
    session: SessionDependency,
    principal: Annotated[Principal, Depends(require_roles("admin"))],
) -> dict[str, Any]:
    if body.expires_at is not None and (
        body.expires_at.tzinfo is None or body.expires_at.utcoffset() is None
    ):
        raise HTTPException(status_code=422, detail="expires_at must include a timezone")
    key, raw_key = await issue_api_key(
        session,
        principal.tenant_id,
        body.label,
        body.role,
        body.expires_at,
    )
    await session.commit()
    return {
        "id": key.id,
        "label": key.label,
        "role": key.role,
        "expires_at": key.expires_at,
        "created_at": key.created_at,
        "api_key": raw_key,
    }


@router.post("/api-keys/{key_id}/revoke")
async def revoke_api_key(
    key_id: UUID,
    session: SessionDependency,
    principal: Annotated[Principal, Depends(require_roles("admin"))],
) -> dict[str, str]:
    result = await session.execute(
        update(ApiKey)
        .where(
            ApiKey.id == key_id,
            ApiKey.tenant_id == principal.tenant_id,
            ApiKey.revoked_at.is_(None),
        )
        .values(revoked_at=datetime.now(UTC))
        .returning(ApiKey.id)
    )
    if result.scalar_one_or_none() is None:
        raise HTTPException(status_code=404, detail="Active API key not found")
    await session.commit()
    return {"status": "revoked"}
