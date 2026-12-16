"""At-least-once publisher from PostgreSQL outbox rows to Redis Streams."""

import asyncio
import logging
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from taskflow.db.models import Job, OutboxEvent
from taskflow.metrics import jobs_dispatched_total, outbox_events_published_total
from taskflow.queue import Priority, RedisStreamQueue

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class _OutboxClaim:
    event_id: UUID
    event_type: str
    aggregate_id: UUID
    payload: dict[str, Any]


class OutboxPublisher:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        queue: RedisStreamQueue,
        batch_size: int = 100,
        claim_timeout_seconds: float = 30,
        retry_delay_seconds: float = 2,
        poll_interval_seconds: float = 1,
    ) -> None:
        if batch_size < 1:
            raise ValueError("batch_size must be positive")
        if min(claim_timeout_seconds, retry_delay_seconds, poll_interval_seconds) <= 0:
            raise ValueError("publisher durations must be positive")
        self.sessions = sessions
        self.queue = queue
        self.batch_size = batch_size
        self.claim_timeout = timedelta(seconds=claim_timeout_seconds)
        self.retry_delay = timedelta(seconds=retry_delay_seconds)
        self.poll_interval_seconds = poll_interval_seconds

    async def publish_once(self) -> int:
        claims = await self._claim_batch()
        published = 0
        for claim in claims:
            try:
                if claim.event_type == "job.queued":
                    priority = Priority(claim.payload.get("priority", Priority.NORMAL.value))
                    dead_letter_data = None
                elif claim.event_type == "job.dead_letter":
                    payload = claim.payload.get("payload")
                    error = claim.payload.get("error")
                    attempt_count = claim.payload.get("attempt_count")
                    if not isinstance(payload, dict) or not isinstance(error, str):
                        raise ValueError("dead-letter event is missing its payload or error")
                    if (
                        not isinstance(attempt_count, int)
                        or isinstance(attempt_count, bool)
                        or attempt_count < 1
                    ):
                        raise ValueError("dead-letter event has an invalid attempt count")
                    dead_letter_data = (payload, error, attempt_count)
                else:
                    raise ValueError(f"unsupported outbox event type: {claim.event_type}")
            except ValueError as validation_error:
                await self._mark_failed(claim.event_id, str(validation_error))
                continue

            try:
                if dead_letter_data is None:
                    await self.queue.enqueue(str(claim.aggregate_id), claim.payload, priority)
                else:
                    payload, dead_letter_error, attempt_count = dead_letter_data
                    await self.queue.enqueue_dead_letter(
                        str(claim.aggregate_id), payload, dead_letter_error, attempt_count
                    )
                await self._mark_published(
                    claim.event_id,
                    claim.aggregate_id if claim.event_type == "job.queued" else None,
                )
                outbox_events_published_total.labels(claim.event_type).inc()
                if claim.event_type == "job.queued":
                    jobs_dispatched_total.labels("outbox").inc()
                published += 1
            except Exception as error:
                logger.exception("Could not publish outbox event %s", claim.event_id)
                await self._retry(claim.event_id, str(error))
        return published

    async def run(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            try:
                published = await self.publish_once()
            except Exception:
                logger.exception("Outbox publisher cycle failed")
                published = 0
            if published == 0:
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=self.poll_interval_seconds)
                except TimeoutError:
                    pass

    async def _claim_batch(self) -> list[_OutboxClaim]:
        now = datetime.now(UTC)
        async with self.sessions() as session, session.begin():
            events = list(
                await session.scalars(
                    select(OutboxEvent)
                    .where(
                        or_(
                            (OutboxEvent.status == "pending") & (OutboxEvent.available_at <= now),
                            (OutboxEvent.status == "publishing")
                            & (OutboxEvent.locked_at <= now - self.claim_timeout),
                        )
                    )
                    .order_by(OutboxEvent.available_at, OutboxEvent.created_at)
                    .limit(self.batch_size)
                    .with_for_update(skip_locked=True)
                )
            )
            claims = [
                _OutboxClaim(event.id, event.event_type, event.aggregate_id, dict(event.payload))
                for event in events
            ]
            for event in events:
                event.status = "publishing"
                event.locked_at = now
                event.attempts += 1
            return claims

    async def _mark_published(self, event_id: UUID, job_id: UUID | None = None) -> None:
        async with self.sessions() as session, session.begin():
            await session.execute(
                update(OutboxEvent)
                .where(OutboxEvent.id == event_id, OutboxEvent.status == "publishing")
                .values(
                    status="published",
                    published_at=datetime.now(UTC),
                    locked_at=None,
                    last_error=None,
                )
            )
            if job_id is not None:
                await session.execute(
                    update(Job)
                    .where(Job.id == job_id, Job.status == "queued")
                    .values(dispatched_at=datetime.now(UTC))
                )

    async def _mark_failed(self, event_id: UUID, error: str) -> None:
        async with self.sessions() as session, session.begin():
            await session.execute(
                update(OutboxEvent)
                .where(OutboxEvent.id == event_id, OutboxEvent.status == "publishing")
                .values(status="failed", locked_at=None, last_error=error[:4000])
            )

    async def _retry(self, event_id: UUID, error: str) -> None:
        async with self.sessions() as session, session.begin():
            await session.execute(
                update(OutboxEvent)
                .where(OutboxEvent.id == event_id, OutboxEvent.status == "publishing")
                .values(
                    status="pending",
                    available_at=datetime.now(UTC) + self.retry_delay,
                    locked_at=None,
                    last_error=error[:4000],
                )
            )
