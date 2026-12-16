from collections.abc import AsyncIterator

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from taskflow.api.dependencies import get_redis
from taskflow.config import Settings
from taskflow.db.session import get_session
from taskflow.main import app


def test_liveness() -> None:
    response = TestClient(app).get("/health/live")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_readiness() -> None:
    class Session:
        async def execute(self, statement: object) -> None:
            return None

    class Redis:
        async def ping(self) -> bool:
            return True

    async def override_session() -> AsyncIterator[Session]:
        yield Session()

    async def override_redis() -> AsyncIterator[Redis]:
        yield Redis()

    app.dependency_overrides[get_session] = override_session
    app.dependency_overrides[get_redis] = override_redis
    try:
        response = TestClient(app).get("/health/ready")
    finally:
        app.dependency_overrides.clear()
    assert response.status_code == 200
    assert response.json() == {"status": "ready"}


def test_versioned_liveness() -> None:
    response = TestClient(app).get("/api/v1/health/live")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_public_metrics_expose_http_request_counts() -> None:
    client = TestClient(app)
    client.get("/health/live")

    response = client.get("/metrics")

    assert response.status_code == 200
    assert "taskflow_http_requests_total" in response.text
    assert 'path="/health/live"' in response.text


def test_production_settings_reject_placeholder_jwt_secret() -> None:
    with pytest.raises(ValidationError):
        Settings(
            app_env="production",
            jwt_secret="replace-with-a-random-secret-at-least-32-characters-long",
        )
