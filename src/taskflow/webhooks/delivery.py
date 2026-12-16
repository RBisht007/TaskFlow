"""Durable asynchronous webhook delivery with HMAC signatures and retry history."""

import asyncio
import hashlib
import hmac
import json
import logging
import os
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Protocol
from uuid import UUID, uuid4

import httpx
from sqlalchemy import and_, func, or_, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from taskflow.config import settings
from taskflow.db.models import (
    OutboxEvent,
    WebhookDelivery,
    WebhookDeliveryAttempt,
    WebhookEndpoint,
)
from taskflow.metrics import webhook_deliveries_total, webhook_delivery_duration_seconds

logger = logging.getLogger(__name__)


class SecretResolutionError(RuntimeError):
    """Raised when a configured webhook signing secret cannot be resolved."""


class SecretResolver(Protocol):
    async def resolve(self, secret_ref: str) -> bytes: ...


class EnvironmentSecretResolver:
    async def resolve(self, secret_ref: str) -> bytes:
        value = os.environ.get(secret_ref)
        if value is None:
            raise SecretResolutionError(f"Webhook secret reference {secret_ref!r} is unset")
        secret = value.encode("utf-8")
        if len(secret) < 32:
            raise SecretResolutionError("Webhook signing secret must be at least 32 bytes")
        return secret


@dataclass(frozen=True, slots=True)
class _DeliveryClaim:
    delivery_id: UUID
    attempt_count: int
    endpoint_url: str
    secret_ref: str
    event_id: UUID
    event_type: str
    event_created_at: datetime
    payload: dict[str, object]


class WebhookDeliveryService:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        secret_resolver: SecretResolver,
        *,
        batch_size: int | None = None,
        max_attempts: int | None = None,
        base_retry_seconds: float | None = None,
        max_retry_seconds: float | None = None,
        claim_timeout_seconds: float | None = None,
        poll_interval_seconds: float | None = None,
        request_timeout_seconds: float | None = None,
    ) -> None:
        self.sessions = sessions
        self.secret_resolver = secret_resolver
        self.batch_size = settings.webhook_batch_size if batch_size is None else batch_size
        self.max_attempts = settings.webhook_max_attempts if max_attempts is None else max_attempts
        self.base_retry_seconds = (
            settings.webhook_retry_base_seconds
            if base_retry_seconds is None
            else base_retry_seconds
        )
        self.max_retry_seconds = (
            settings.webhook_retry_max_seconds if max_retry_seconds is None else max_retry_seconds
        )
        self.claim_timeout = timedelta(
            seconds=(
                settings.webhook_claim_timeout_seconds
                if claim_timeout_seconds is None
                else claim_timeout_seconds
            )
        )
        self.poll_interval_seconds = (
            settings.webhook_poll_interval_seconds
            if poll_interval_seconds is None
            else poll_interval_seconds
        )
        self.request_timeout_seconds = (
            settings.webhook_timeout_seconds
            if request_timeout_seconds is None
            else request_timeout_seconds
        )
        if self.batch_size < 1 or self.max_attempts < 1:
            raise ValueError("webhook batch size and max attempts must be positive")
        if (
            min(
                self.base_retry_seconds,
                self.max_retry_seconds,
                self.claim_timeout.total_seconds(),
                self.poll_interval_seconds,
                self.request_timeout_seconds,
            )
            <= 0
        ):
            raise ValueError("webhook timing settings must be positive")
        if self.base_retry_seconds > self.max_retry_seconds:
            raise ValueError("webhook base retry delay must not exceed its maximum")

    async def run_once(self, client: httpx.AsyncClient | None = None) -> int:
        await self._materialize_deliveries()
        claims = await self._claim_due_deliveries()
        if not claims:
            return 0
        if client is not None:
            await self._dispatch(claims, client)
        else:
            async with httpx.AsyncClient(
                timeout=self.request_timeout_seconds,
                follow_redirects=False,
            ) as request_client:
                await self._dispatch(claims, request_client)
        return len(claims)

    async def run(self, stop_event: asyncio.Event) -> None:
        async with httpx.AsyncClient(
            timeout=self.request_timeout_seconds,
            follow_redirects=False,
        ) as client:
            while not stop_event.is_set():
                try:
                    processed = await self.run_once(client)
                except SQLAlchemyError:
                    logger.exception("Webhook delivery database cycle failed")
                    processed = 0
                if processed == 0:
                    try:
                        await asyncio.wait_for(
                            stop_event.wait(), timeout=self.poll_interval_seconds
                        )
                    except TimeoutError:
                        pass

    async def _materialize_deliveries(self) -> int:
        async with self.sessions() as session, session.begin():
            endpoint_match = and_(
                WebhookEndpoint.tenant_id == OutboxEvent.tenant_id,
                WebhookEndpoint.enabled.is_(True),
            )
            delivery_match = and_(
                WebhookDelivery.endpoint_id == WebhookEndpoint.id,
                WebhookDelivery.event_id == OutboxEvent.id,
            )
            rows = (
                await session.execute(
                    select(OutboxEvent, WebhookEndpoint)
                    .join(WebhookEndpoint, endpoint_match)
                    .outerjoin(WebhookDelivery, delivery_match)
                    .where(
                        WebhookDelivery.id.is_(None),
                        WebhookEndpoint.created_at <= OutboxEvent.created_at,
                        or_(
                            WebhookEndpoint.event_types == [],
                            func.jsonb_exists(
                                WebhookEndpoint.event_types,
                                OutboxEvent.event_type,
                            ),
                        ),
                    )
                    .order_by(OutboxEvent.created_at, WebhookEndpoint.id)
                    .limit(self.batch_size)
                    .with_for_update(of=OutboxEvent, skip_locked=True)
                )
            ).all()
            created = 0
            for event, endpoint in rows:
                if endpoint.event_types and event.event_type not in endpoint.event_types:
                    continue
                session.add(
                    WebhookDelivery(
                        id=uuid4(),
                        endpoint_id=endpoint.id,
                        event_id=event.id,
                        status="pending",
                        attempt_count=0,
                        next_attempt_at=datetime.now(UTC),
                    )
                )
                created += 1
            await session.flush()
        return created

    async def _claim_due_deliveries(self) -> list[_DeliveryClaim]:
        now = datetime.now(UTC)
        stale_before = now - self.claim_timeout
        async with self.sessions() as session, session.begin():
            rows = (
                await session.execute(
                    select(WebhookDelivery, WebhookEndpoint, OutboxEvent)
                    .join(WebhookEndpoint, WebhookEndpoint.id == WebhookDelivery.endpoint_id)
                    .join(OutboxEvent, OutboxEvent.id == WebhookDelivery.event_id)
                    .where(
                        WebhookEndpoint.enabled.is_(True),
                        or_(
                            and_(
                                WebhookDelivery.status == "pending",
                                WebhookDelivery.next_attempt_at <= now,
                            ),
                            and_(
                                WebhookDelivery.status == "delivering",
                                WebhookDelivery.locked_at <= stale_before,
                            ),
                        ),
                    )
                    .order_by(WebhookDelivery.next_attempt_at, WebhookDelivery.id)
                    .limit(self.batch_size)
                    .with_for_update(skip_locked=True)
                )
            ).all()
            claims: list[_DeliveryClaim] = []
            for delivery, endpoint, event in rows:
                if delivery.status == "delivering":
                    session.add(
                        WebhookDeliveryAttempt(
                            id=uuid4(),
                            delivery_id=delivery.id,
                            attempted_at=delivery.locked_at or now,
                            error="Delivery claim expired before its result was recorded",
                            duration_ms=0,
                        )
                    )
                    if delivery.attempt_count >= self.max_attempts:
                        delivery.status = "failed"
                        delivery.locked_at = None
                        delivery.last_error = (
                            "Delivery claim expired after the maximum number of attempts"
                        )
                        continue
                delivery.status = "delivering"
                delivery.locked_at = now
                delivery.attempt_count += 1
                claims.append(
                    _DeliveryClaim(
                        delivery_id=delivery.id,
                        attempt_count=delivery.attempt_count,
                        endpoint_url=endpoint.url,
                        secret_ref=endpoint.secret_ref,
                        event_id=event.id,
                        event_type=event.event_type,
                        event_created_at=event.created_at,
                        payload=dict(event.payload),
                    )
                )
        return claims

    async def _dispatch(
        self,
        claims: list[_DeliveryClaim],
        client: httpx.AsyncClient,
    ) -> None:
        for claim in claims:
            started = time.monotonic()
            response_status: int | None = None
            error: str | None = None
            try:
                secret = await self.secret_resolver.resolve(claim.secret_ref)
                body = json.dumps(
                    {
                        "id": str(claim.event_id),
                        "type": claim.event_type,
                        "created_at": claim.event_created_at.isoformat(),
                        "data": claim.payload,
                    },
                    separators=(",", ":"),
                    sort_keys=True,
                ).encode("utf-8")
                signature = hmac.new(secret, body, hashlib.sha256).hexdigest()
                response = await client.post(
                    claim.endpoint_url,
                    content=body,
                    headers={
                        "Content-Type": "application/json",
                        "X-TaskFlow-Event": claim.event_type,
                        "X-TaskFlow-Event-Id": str(claim.event_id),
                        "X-TaskFlow-Signature": f"sha256={signature}",
                    },
                )
                response_status = response.status_code
                if not 200 <= response.status_code < 300:
                    error = f"Webhook endpoint returned HTTP {response.status_code}"
            except (SecretResolutionError, httpx.HTTPError) as delivery_error:
                error = f"{type(delivery_error).__name__}: {delivery_error}"[:4000]
            duration_ms = max(0, int((time.monotonic() - started) * 1000))
            await self._record_attempt(claim, response_status, error, duration_ms)
            webhook_deliveries_total.labels("failed" if error is not None else "succeeded").inc()
            webhook_delivery_duration_seconds.observe(duration_ms / 1000)

    async def _record_attempt(
        self,
        claim: _DeliveryClaim,
        response_status: int | None,
        error: str | None,
        duration_ms: int,
    ) -> None:
        now = datetime.now(UTC)
        succeeded = error is None and response_status is not None
        if succeeded:
            next_status = "delivered"
            next_attempt_at = now
        elif claim.attempt_count >= self.max_attempts:
            next_status = "failed"
            next_attempt_at = now
        else:
            next_status = "pending"
            delay = min(
                self.max_retry_seconds,
                self.base_retry_seconds * (2 ** (claim.attempt_count - 1)),
            )
            next_attempt_at = now + timedelta(seconds=delay)

        async with self.sessions() as session, session.begin():
            delivery = await session.scalar(
                select(WebhookDelivery)
                .where(
                    WebhookDelivery.id == claim.delivery_id,
                    WebhookDelivery.status == "delivering",
                    WebhookDelivery.attempt_count == claim.attempt_count,
                )
                .with_for_update()
            )
            if delivery is None:
                logger.warning(
                    "Webhook delivery claim %s was replaced before its attempt was recorded",
                    claim.delivery_id,
                )
                return
            session.add(
                WebhookDeliveryAttempt(
                    id=uuid4(),
                    delivery_id=claim.delivery_id,
                    attempted_at=now,
                    response_status=response_status,
                    error=error,
                    duration_ms=duration_ms,
                )
            )
            delivery.status = next_status
            delivery.next_attempt_at = next_attempt_at
            delivery.locked_at = None
            delivery.response_status = response_status
            delivery.last_error = error
            if succeeded:
                delivery.delivered_at = now


async def run_delivery_service() -> None:
    from taskflow.db.session import SessionFactory

    service = WebhookDeliveryService(SessionFactory, EnvironmentSecretResolver())
    await service.run(asyncio.Event())


if __name__ == "__main__":
    asyncio.run(run_delivery_service())
