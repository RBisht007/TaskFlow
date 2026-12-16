"""Container health checks for TaskFlow HTTP and metrics endpoints."""

import argparse
import sys
from urllib.error import URLError
from urllib.request import urlopen

from taskflow.config import settings


def is_healthy(role: str) -> bool:
    if role == "api":
        url = f"http://127.0.0.1:{settings.app_port}/health/ready"
        expected = b'"status":"ready"'
    else:
        url = f"http://127.0.0.1:{settings.metrics_port}/metrics"
        expected = f'taskflow_service_up{{service="{role}"}} 1.0'.encode()
    try:
        with urlopen(url, timeout=2) as response:
            body = response.read()
            if response.status != 200 or expected not in body:
                return False
            if role == "worker":
                return any(
                    line.startswith(b"taskflow_workers_up{") and line.endswith(b" 1.0")
                    for line in body.splitlines()
                )
            return True
    except (OSError, URLError):
        return False


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("role", choices=("api", "worker", "scheduler", "outbox", "webhook"))
    if not is_healthy(parser.parse_args().role):
        sys.exit(1)


if __name__ == "__main__":
    main()
