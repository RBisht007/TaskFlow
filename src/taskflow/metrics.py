"""Prometheus metrics shared by the API and background service processes."""

import time
from collections.abc import Iterator
from contextlib import contextmanager

from prometheus_client import Counter, Gauge, Histogram

http_requests_total = Counter(
    "taskflow_http_requests_total",
    "HTTP requests served by TaskFlow",
    ("method", "path", "status"),
)
http_request_duration_seconds = Histogram(
    "taskflow_http_request_duration_seconds",
    "HTTP request latency in seconds",
    ("method", "path"),
)
jobs_submitted_total = Counter(
    "taskflow_jobs_submitted_total", "Jobs durably submitted through the API"
)
jobs_started_total = Counter("taskflow_jobs_started_total", "Job attempts started by workers")
job_attempts_total = Counter(
    "taskflow_job_attempts_total",
    "Job attempts completed by workers",
    ("outcome",),
)
jobs_completed_total = Counter("taskflow_jobs_completed_total", "Jobs completed successfully")
jobs_failed_total = Counter("taskflow_jobs_failed_total", "Jobs moved to a terminal failed state")
jobs_retried_total = Counter("taskflow_jobs_retried_total", "Job attempts scheduled for retry")
jobs_dispatched_total = Counter(
    "taskflow_jobs_dispatched_total",
    "Jobs dispatched to Redis Streams",
    ("source",),
)
job_execution_duration_seconds = Histogram(
    "taskflow_job_execution_duration_seconds",
    "Time spent executing a claimed job attempt in seconds",
)
active_worker_jobs = Gauge(
    "taskflow_active_worker_jobs", "Jobs currently executing", ("worker_id",)
)
workers_up = Gauge("taskflow_workers_up", "Worker process heartbeat state", ("worker_id",))
service_up = Gauge("taskflow_service_up", "Background service process readiness", ("service",))
outbox_events_published_total = Counter(
    "taskflow_outbox_events_published_total",
    "Outbox events successfully published",
    ("event_type",),
)
webhook_deliveries_total = Counter(
    "taskflow_webhook_deliveries_total",
    "Webhook delivery attempts by outcome",
    ("outcome",),
)
webhook_delivery_duration_seconds = Histogram(
    "taskflow_webhook_delivery_duration_seconds",
    "Webhook delivery attempt duration in seconds",
)


@contextmanager
def observe_job_execution(worker_id: str) -> Iterator[None]:
    active_worker_jobs.labels(worker_id).inc()
    jobs_started_total.inc()
    started_at = time.perf_counter()
    try:
        yield
    finally:
        job_execution_duration_seconds.observe(time.perf_counter() - started_at)
        active_worker_jobs.labels(worker_id).dec()
