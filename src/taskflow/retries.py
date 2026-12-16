"""Durable retry decisions with bounded exponential backoff and jitter."""

from __future__ import annotations

import random
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from math import ceil, log2
from typing import TYPE_CHECKING

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from taskflow.config import settings
from taskflow.db.models import Job, JobAttempt, OutboxEvent
from taskflow.metrics import jobs_retried_total
from taskflow.scheduler import TaskScheduler

if TYPE_CHECKING:
    from taskflow.workers.jobs import JobExecution


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    max_attempts: int = 3
    base_delay_seconds: float = 1
    max_delay_seconds: float = 300
    jitter_ratio: float = 0.2

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be positive")
        if self.base_delay_seconds <= 0 or self.max_delay_seconds <= 0:
            raise ValueError("retry delays must be positive")
        if self.base_delay_seconds > self.max_delay_seconds:
            raise ValueError("base delay must not exceed maximum delay")
        if not 0 <= self.jitter_ratio <= 1:
            raise ValueError("jitter_ratio must be between zero and one")

    @classmethod
    def from_settings(cls) -> RetryPolicy:
        return cls(
            max_attempts=settings.retry_max_attempts,
            base_delay_seconds=settings.retry_base_delay_seconds,
            max_delay_seconds=settings.retry_max_delay_seconds,
            jitter_ratio=settings.retry_jitter_ratio,
        )

    def delay_seconds(
        self,
        attempt_number: int,
        random_value: Callable[[float, float], float] = random.uniform,
    ) -> float:
        if attempt_number < 1:
            raise ValueError("attempt_number must be positive")
        steps = attempt_number - 1
        if self.base_delay_seconds >= self.max_delay_seconds:
            exponential = self.max_delay_seconds
        else:
            steps_until_cap = ceil(log2(self.max_delay_seconds / self.base_delay_seconds))
            exponential = (
                self.max_delay_seconds
                if steps >= steps_until_cap
                else self.base_delay_seconds * (2**steps)
            )
        jitter = self.jitter_ratio
        return min(
            self.max_delay_seconds,
            exponential * random_value(1 - jitter, 1 + jitter),
        )


class RetryDisposition(StrEnum):
    RETRY_SCHEDULED = "retry_scheduled"
    DEAD_LETTERED = "dead_lettered"
    OWNERSHIP_LOST = "ownership_lost"


@dataclass(frozen=True, slots=True)
class RetryResult:
    disposition: RetryDisposition
    attempt_number: int | None = None
    run_at: datetime | None = None


class RetryManager:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        scheduler: TaskScheduler,
        policy: RetryPolicy | None = None,
        random_value: Callable[[float, float], float] = random.uniform,
    ) -> None:
        self.sessions = sessions
        self.scheduler = scheduler
        self.policy = RetryPolicy.from_settings() if policy is None else policy
        self.random_value = random_value

    async def handle_failure(
        self,
        execution: JobExecution,
        worker_id: str,
        error: str,
    ) -> RetryResult:
        now = datetime.now(UTC)
        safe_error = error[:4000]
        result: RetryResult
        async with self.sessions() as session, session.begin():
            job = await session.scalar(
                select(Job)
                .where(
                    Job.id == execution.job_id,
                    Job.status == "running",
                    Job.locked_by == worker_id,
                )
                .with_for_update()
            )
            attempt = await session.scalar(
                select(JobAttempt)
                .where(
                    JobAttempt.id == execution.attempt_id,
                    JobAttempt.job_id == execution.job_id,
                    JobAttempt.status == "running",
                )
                .with_for_update()
            )
            if job is None or attempt is None:
                return RetryResult(RetryDisposition.OWNERSHIP_LOST)

            attempt.status = "failed"
            attempt.finished_at = now
            attempt.error_message = safe_error
            if attempt.attempt_number < self.policy.max_attempts:
                delay = self.policy.delay_seconds(
                    attempt.attempt_number, self.random_value
                )
                run_at = now + timedelta(seconds=delay)
                job.status = "queued"
                job.available_at = run_at
                job.dispatched_at = None
                job.locked_by = None
                job.locked_at = None
                result = RetryResult(
                    RetryDisposition.RETRY_SCHEDULED,
                    attempt_number=attempt.attempt_number,
                    run_at=run_at,
                )
            else:
                job.status = "failed"
                job.locked_by = None
                job.locked_at = None
                session.add(
                    OutboxEvent(
                        tenant_id=job.tenant_id,
                        event_type="job.dead_letter",
                        aggregate_id=job.id,
                        payload={
                            "payload": dict(job.payload),
                            "error": safe_error,
                            "attempt_count": attempt.attempt_number,
                        },
                        status="pending",
                        attempts=0,
                        available_at=now,
                    )
                )
                result = RetryResult(
                    RetryDisposition.DEAD_LETTERED,
                    attempt_number=attempt.attempt_number,
                )

        if result.disposition is RetryDisposition.RETRY_SCHEDULED:
            if result.run_at is None:
                raise RuntimeError("retry decision is missing its scheduled time")
            jobs_retried_total.inc()
            await self.scheduler.index_job(execution.job_id, result.run_at)
        return result
