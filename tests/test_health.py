from collections.abc import AsyncIterator

from fastapi.testclient import TestClient

from taskflow.api.dependencies import get_redis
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
