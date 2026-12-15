"""Durable job and attempt state transitions."""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol
from uuid import UUID

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from taskflow.db.models import Job, JobAttempt


@dataclass(frozen=True, slots=True)
class JobExecution:
    job_id: UUID
    attempt_id: UUID
    payload: dict[str, Any]


@dataclass(frozen=True, slots=True)
class JobClaim:
    execution: JobExecution | None
    acknowledge_message: bool


class JobStore(Protocol):
    async def claim(self, job_id: str, queue_name: str, worker_id: str) -> JobClaim: ...

    async def succeed(self, execution: JobExecution, worker_id: str) -> bool: ...

    async def fail(self, execution: JobExecution, worker_id: str, error: str) -> bool: ...


class DurableJobStore:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        stale_after_seconds: float = 120,
    ) -> None:
        if stale_after_seconds <= 0:
            raise ValueError("stale_after_seconds must be positive")
        self.sessions = sessions
        self.stale_after = timedelta(seconds=stale_after_seconds)

    async def claim(self, job_id: str, queue_name: str, worker_id: str) -> JobClaim:
        try:
            parsed_job_id = UUID(job_id)
        except ValueError:
            return JobClaim(None, True)

        now = datetime.now(UTC)
        async with self.sessions() as session, session.begin():
            job = await session.scalar(select(Job).where(Job.id == parsed_job_id).with_for_update())
            if job is None or job.queue_name != queue_name:
                return JobClaim(None, True)

            if (
                job.status == "queued"
                and job.available_at is not None
                and job.available_at > now
            ):
                return JobClaim(None, False)

            if job.status == "running":
                if job.locked_at is not None and job.locked_at > now - self.stale_after:
                    return JobClaim(None, False)
                stale_attempts = await session.scalars(
                    select(JobAttempt)
                    .where(JobAttempt.job_id == job.id, JobAttempt.status == "running")
                    .with_for_update()
                )
                for attempt in stale_attempts:
                    attempt.status = "failed"
                    attempt.finished_at = now
                    attempt.error_message = "Worker lease expired before completion"
            elif job.status != "queued":
                return JobClaim(None, True)

            latest_attempt = await session.scalar(
                select(func.max(JobAttempt.attempt_number)).where(JobAttempt.job_id == job.id)
            )
            attempt = JobAttempt(
                job_id=job.id,
                attempt_number=(latest_attempt or 0) + 1,
                status="running",
                worker_id=worker_id,
                started_at=now,
            )
            job.status = "running"
            job.locked_by = worker_id
            job.locked_at = now
            session.add(attempt)
            await session.flush()
            return JobClaim(JobExecution(job.id, attempt.id, dict(job.payload)), False)

    async def succeed(self, execution: JobExecution, worker_id: str) -> bool:
        return await self._finish(execution, worker_id, "succeeded", None)

    async def fail(self, execution: JobExecution, worker_id: str, error: str) -> bool:
        return await self._finish(execution, worker_id, "failed", error)

    async def _finish(
        self,
        execution: JobExecution,
        worker_id: str,
        status: str,
        error: str | None,
    ) -> bool:
        now = datetime.now(UTC)
        async with self.sessions() as session, session.begin():
            result = await session.execute(
                update(Job)
                .where(
                    Job.id == execution.job_id,
                    Job.status == "running",
                    Job.locked_by == worker_id,
                )
                .values(
                    status=status,
                    locked_by=None,
                    locked_at=None,
                    updated_at=now,
                )
                .returning(Job.id)
            )
            if result.scalar_one_or_none() is None:
                return False
            attempt_result = await session.execute(
                update(JobAttempt)
                .where(
                    JobAttempt.id == execution.attempt_id,
                    JobAttempt.job_id == execution.job_id,
                    JobAttempt.status == "running",
                )
                .values(status=status, finished_at=now, error_message=error)
                .returning(JobAttempt.id)
            )
            if attempt_result.scalar_one_or_none() is None:
                raise RuntimeError("claimed job attempt is no longer running")
        return True
