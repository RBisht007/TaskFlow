"""Submit and measure 100, 1,000, or 10,000 end-to-end no-op jobs."""

import argparse
import asyncio
import json
import math
import os
import statistics
import time
from uuid import uuid4

import httpx

STATUSES = ("queued", "running", "succeeded", "failed", "cancelled")


def percentile(samples: list[float], percentage: float) -> float:
    if not samples:
        return 0.0
    ordered = sorted(samples)
    position = math.ceil(percentage * len(ordered)) - 1
    return ordered[max(0, position)]


async def run_load_test(args: argparse.Namespace) -> int:
    run_id = uuid4().hex
    queue_name = "default"
    headers = {"X-API-Key": args.api_key}
    timeout = httpx.Timeout(30)
    limits = httpx.Limits(
        max_connections=args.concurrency,
        max_keepalive_connections=args.concurrency,
    )
    submit_latencies: list[float] = []
    semaphore = asyncio.Semaphore(args.concurrency)

    async with httpx.AsyncClient(
        base_url=args.base_url.rstrip("/"),
        headers=headers,
        timeout=timeout,
        limits=limits,
    ) as client:

        async def submit(index: int) -> None:
            request = {
                "queue_name": queue_name,
                "payload": {"task_type": "taskflow.noop", "sequence": index},
                "idempotency_key": f"{run_id}-{index}",
            }
            while True:
                async with semaphore:
                    started_at = time.perf_counter()
                    response = await client.post("/api/v1/jobs", json=request)
                    elapsed = time.perf_counter() - started_at
                if response.status_code == httpx.codes.TOO_MANY_REQUESTS:
                    retry_after = float(response.headers.get("Retry-After", "1"))
                    await asyncio.sleep(max(0.1, retry_after))
                    continue
                response.raise_for_status()
                submit_latencies.append(elapsed)
                return

        run_started = time.perf_counter()
        await asyncio.gather(*(submit(index) for index in range(args.count)))
        submission_seconds = time.perf_counter() - run_started

        deadline = run_started + args.wait_timeout
        states: dict[str, int] = {}
        while time.perf_counter() < deadline:
            for job_status in STATUSES:
                response = await client.get(
                    "/api/v1/jobs",
                    params={
                        "queue_name": queue_name,
                        "status": job_status,
                        "limit": 1,
                    },
                )
                response.raise_for_status()
                states[job_status] = int(response.json()["total"])
            if states["succeeded"] + states["failed"] + states["cancelled"] == args.count:
                break
            await asyncio.sleep(args.poll_interval)
        completion_seconds = time.perf_counter() - run_started

    completed = states.get("succeeded", 0) + states.get("failed", 0) + states.get(
        "cancelled", 0
    )
    report = {
        "count": args.count,
        "queue_name": queue_name,
        "submitted": len(submit_latencies),
        "submission_seconds": round(submission_seconds, 3),
        "submission_jobs_per_second": round(args.count / submission_seconds, 2),
        "submission_latency_ms_p50": round(statistics.median(submit_latencies) * 1000, 2),
        "submission_latency_ms_p95": round(percentile(submit_latencies, 0.95) * 1000, 2),
        "completion_seconds": round(completion_seconds, 3),
        "terminal_jobs_per_second": round(completed / completion_seconds, 2),
        "states": states,
        "wait_timeout_seconds": args.wait_timeout,
    }
    print(json.dumps(report, indent=2, sort_keys=True))

    if completed != args.count:
        return 2
    return int(states["failed"] > 0 or states["cancelled"] > 0)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("count", type=int, choices=(100, 1000, 10000))
    parser.add_argument(
        "--base-url",
        default="http://127.0.0.1:8000",
        help="TaskFlow API base URL",
    )
    parser.add_argument(
        "--api-key",
        default=os.environ.get("TASKFLOW_API_KEY"),
        help="tenant API key; defaults to TASKFLOW_API_KEY",
    )
    parser.add_argument("--concurrency", type=int, default=25)
    parser.add_argument("--wait-timeout", type=float, default=900)
    parser.add_argument("--poll-interval", type=float, default=1)
    args = parser.parse_args()
    if not args.api_key:
        parser.error("set TASKFLOW_API_KEY or pass --api-key")
    if args.concurrency < 1:
        parser.error("--concurrency must be positive")
    if args.wait_timeout <= 0 or args.poll_interval <= 0:
        parser.error("--wait-timeout and --poll-interval must be positive")
    raise SystemExit(asyncio.run(run_load_test(args)))


if __name__ == "__main__":
    main()
