from fastapi import FastAPI

from taskflow import __version__

app = FastAPI(title="TaskFlow API", version=__version__)


@app.get("/health/live")
async def liveness() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/health/ready")
async def readiness() -> dict[str, str]:
    return {"status": "ready"}
