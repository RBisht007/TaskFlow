"""Authentication, authorization, and API request limits."""

from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, datetime
from typing import Annotated

from fastapi import Depends, Header, HTTPException, Request, status
from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy.ext.asyncio import AsyncSession

from taskflow.api.auth import Principal, authenticate_api_key
from taskflow.config import settings
from taskflow.db.session import get_session

RATE_LIMIT_SCRIPT = """
local count = redis.call('INCR', KEYS[1])
if count == 1 then
    redis.call('EXPIRE', KEYS[1], ARGV[1])
end
return {count, redis.call('TTL', KEYS[1])}
"""

SessionDependency = Annotated[AsyncSession, Depends(get_session)]


async def get_redis(request: Request) -> AsyncIterator[Redis]:
    redis: Redis = request.app.state.redis
    yield redis


async def current_principal(
    session: SessionDependency,
    api_key: Annotated[str | None, Header(alias="X-API-Key")] = None,
) -> Principal:
    if not api_key:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="API key required",
            headers={"WWW-Authenticate": "ApiKey"},
        )
    principal = await authenticate_api_key(session, api_key)
    await session.rollback()
    if principal is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or expired API key",
            headers={"WWW-Authenticate": "ApiKey"},
        )
    return principal


def require_roles(*roles: str) -> Callable[..., Awaitable[Principal]]:
    async def dependency(
        principal: Annotated[Principal, Depends(current_principal)],
    ) -> Principal:
        if principal.role not in roles:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Insufficient role",
            )
        return principal

    return dependency


async def enforce_rate_limit(
    principal: Annotated[Principal, Depends(current_principal)],
    redis: Annotated[Redis, Depends(get_redis)],
) -> None:
    now = datetime.now(UTC)
    window = int(now.timestamp()) // 60
    key = f"taskflow:api:rate:{principal.tenant_id}:{window}"
    rate_limit_script = redis.register_script(RATE_LIMIT_SCRIPT)
    try:
        result = await rate_limit_script(keys=[key], args=["60"])
    except RedisError as error:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Rate limiting service is unavailable",
        ) from error
    count, ttl = int(result[0]), max(1, int(result[1]))
    if count > settings.api_rate_limit_per_minute:
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail="API rate limit exceeded",
            headers={"Retry-After": str(ttl)},
        )
