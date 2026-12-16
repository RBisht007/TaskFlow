"""Entrypoint for the API and independently managed background services."""

import argparse
import asyncio
import importlib
import logging
import os
import signal
from types import FrameType
from typing import Any

import uvicorn
from prometheus_client import start_http_server
from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from taskflow.config import settings
from taskflow.db.session import SessionFactory, engine
from taskflow.metrics import service_up
from taskflow.outbox import OutboxPublisher
from taskflow.queue import RedisStreamQueue
from taskflow.scheduler import TaskScheduler
from taskflow.webhooks.delivery import EnvironmentSecretResolver, WebhookDeliveryService
from taskflow.workers import TaskContext, TaskRegistry, Worker

logger = logging.getLogger(__name__)


async def _noop_handler(_context: TaskContext, _payload: dict[str, Any]) -> None:
    return None


def _task_registry() -> TaskRegistry:
    registry = TaskRegistry()
    registry.register("taskflow.noop", _noop_handler)
    module_name = os.environ.get("TASKFLOW_TASKS_MODULE")
    if module_name is not None:
        module = importlib.import_module(module_name)
        register_tasks = getattr(module, "register_tasks", None)
        if not callable(register_tasks):
            raise TypeError(f"{module_name!r} must export register_tasks(registry)")
        register_tasks(registry)
    return registry


async def _check_dependencies(redis: Redis) -> None:
    await redis.ping()
    async with engine.connect() as connection:
        await connection.execute(text("SELECT 1"))


async def _monitor_dependencies(
    redis: Redis,
    role: str,
    stop_event: asyncio.Event,
) -> None:
    while not stop_event.is_set():
        try:
            await _check_dependencies(redis)
        except (RedisError, SQLAlchemyError):
            service_up.labels(role).set(0)
            logger.exception("%s dependency health check failed", role)
        else:
            service_up.labels(role).set(1)
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=5)
        except TimeoutError:
            pass


def _install_signal_handlers(stop_event: asyncio.Event) -> None:
    loop = asyncio.get_running_loop()

    def request_stop(_signum: int, _frame: FrameType | None) -> None:
        loop.call_soon_threadsafe(stop_event.set)

    for signum in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(signum, stop_event.set)
        except NotImplementedError:
            signal.signal(signum, request_stop)


async def _run_worker(worker: Worker, stop_event: asyncio.Event) -> None:
    worker_task = asyncio.create_task(worker.run())
    stop_task = asyncio.create_task(stop_event.wait())
    try:
        done, _ = await asyncio.wait(
            (worker_task, stop_task),
            return_when=asyncio.FIRST_COMPLETED,
        )
        if stop_task in done:
            worker.request_stop()
        await worker_task
    finally:
        if not stop_task.done():
            stop_task.cancel()
            await asyncio.gather(stop_task, return_exceptions=True)


async def run_service(role: str) -> None:
    if role == "api":
        server = uvicorn.Server(
            uvicorn.Config(
                "taskflow.main:app",
                host=settings.app_host,
                port=settings.app_port,
                log_level=settings.log_level.lower(),
            )
        )
        await server.serve()
        return

    if role not in {"worker", "scheduler", "outbox", "webhook"}:
        raise ValueError(f"unsupported TaskFlow service role: {role}")

    redis = Redis.from_url(settings.redis_url, decode_responses=True)
    metrics_server, metrics_thread = start_http_server(settings.metrics_port, addr="0.0.0.0")
    service_up.labels(role).set(0)
    stop_event = asyncio.Event()
    _install_signal_handlers(stop_event)
    monitor_task: asyncio.Task[None] | None = None
    try:
        await _check_dependencies(redis)
        service_up.labels(role).set(1)
        monitor_task = asyncio.create_task(_monitor_dependencies(redis, role, stop_event))
        queue = RedisStreamQueue(redis)
        if role == "worker":
            await _run_worker(Worker(queue, _task_registry()), stop_event)
        elif role == "scheduler":
            await TaskScheduler(redis, queue, SessionFactory).run(stop_event)
        elif role == "outbox":
            await OutboxPublisher(SessionFactory, queue).run(stop_event)
        else:
            await WebhookDeliveryService(
                SessionFactory, EnvironmentSecretResolver()
            ).run(stop_event)
    finally:
        service_up.labels(role).set(0)
        stop_event.set()
        if monitor_task is not None:
            await monitor_task
        await redis.aclose()
        await engine.dispose()
        metrics_server.shutdown()
        metrics_server.server_close()
        metrics_thread.join(timeout=5)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run a TaskFlow service process")
    parser.add_argument("role", choices=("api", "worker", "scheduler", "outbox", "webhook"))
    role = parser.parse_args().role
    logging.basicConfig(
        level=settings.log_level,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    asyncio.run(run_service(role))


if __name__ == "__main__":
    main()
