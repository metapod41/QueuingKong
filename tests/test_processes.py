"""End-to-end check that each application runs as an independent process.

The other tests call the apps in-process. This one starts every application
with ``python -m <module>`` exactly as a developer would, on a free port, and
talks to it over real TCP.
"""

import os
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx
import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
STARTUP_TIMEOUT_SECONDS = 20.0

APPLICATIONS = [
    ("gateway.main", "GATEWAY_", "gateway"),
    ("services.user_service.main", "USER_SERVICE_", "user-service"),
    ("services.product_service.main", "PRODUCT_SERVICE_", "product-service"),
    ("services.notification_service.main", "NOTIFICATION_SERVICE_", "notification-service"),
]


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _wait_for_health(url: str, process: subprocess.Popen[bytes]) -> httpx.Response:
    deadline = time.monotonic() + STARTUP_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        if process.poll() is not None:
            output = process.stdout.read().decode(errors="replace") if process.stdout else ""
            pytest.fail(f"Process exited early with code {process.returncode}:\n{output}")
        try:
            return httpx.get(url, timeout=1.0)
        except httpx.TransportError:
            time.sleep(0.2)
    pytest.fail(f"{url} did not respond within {STARTUP_TIMEOUT_SECONDS}s")


@pytest.mark.integration
def test_all_applications_run_as_independent_processes() -> None:
    processes: list[subprocess.Popen[bytes]] = []
    endpoints: list[tuple[str, str]] = []
    try:
        for module, prefix, service_name in APPLICATIONS:
            port = _free_port()
            env = {**os.environ, f"{prefix}PORT": str(port), f"{prefix}ENVIRONMENT": "testing"}
            processes.append(
                subprocess.Popen(
                    [sys.executable, "-m", module],
                    cwd=PROJECT_ROOT,
                    env=env,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                )
            )
            endpoints.append((f"http://127.0.0.1:{port}/health", service_name))

        for process, (url, service_name) in zip(processes, endpoints, strict=True):
            response = _wait_for_health(url, process)
            assert response.status_code == 200
            assert response.json()["service"] == service_name
            assert response.json()["environment"] == "testing"

        # Independence: stopping one service leaves the others serving.
        processes[1].terminate()
        processes[1].wait(timeout=10)
        for url, _ in endpoints[:1] + endpoints[2:]:
            assert httpx.get(url, timeout=2.0).status_code == 200
    finally:
        for process in processes:
            if process.poll() is None:
                process.terminate()
        for process in processes:
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
