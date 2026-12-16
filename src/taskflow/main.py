import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated

from fastapi import Depends, FastAPI, HTTPException, status
from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from starlette.middleware.base import RequestResponseEndpoint
from starlette.requests import Request
from starlette.responses import Response

from taskflow import __version__
from taskflow.api.dependencies import SessionDependency, get_redis
from taskflow.api.routes import public_router
from taskflow.api.routes import router as api_router
from taskflow.config import settings
from taskflow.db.session import engine
from taskflow.metrics import http_request_duration_seconds, http_requests_total


@asynccontextmanager
async def lifespan(application: FastAPI) -> AsyncIterator[None]:
    redis = Redis.from_url(settings.redis_url, decode_responses=True)
    application.state.redis = redis
    try:
        yield
    finally:
        await redis.aclose()
        await engine.dispose()


app = FastAPI(title="TaskFlow API", version=__version__, lifespan=lifespan)
app.include_router(api_router)
RedisDependency = Annotated[Redis, Depends(get_redis)]


@app.middleware("http")
async def record_http_metrics(
    request: Request,
    call_next: RequestResponseEndpoint,
) -> Response:
    started_at = time.perf_counter()
    status_code = status.HTTP_500_INTERNAL_SERVER_ERROR
    try:
        response = await call_next(request)
        status_code = response.status_code
        return response
    finally:
        route = request.scope.get("route")
        path = getattr(route, "path", "unmatched")
        http_requests_total.labels(request.method, path, str(status_code)).inc()
        http_request_duration_seconds.labels(request.method, path).observe(
            time.perf_counter() - started_at
        )


@public_router.get("/health/live")
@public_router.get("/api/v1/health/live")
async def liveness() -> dict[str, str]:
    return {"status": "ok"}


@public_router.get("/health/ready")
@public_router.get("/api/v1/health/ready")
async def readiness(
    session: SessionDependency,
    redis: RedisDependency,
) -> dict[str, str]:
    try:
        await session.execute(text("SELECT 1"))
        await redis.ping()
    except (SQLAlchemyError, RedisError) as error:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Service dependencies are not ready",
        ) from error
    return {"status": "ready"}


app.include_router(public_router)
