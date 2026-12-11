"""End-to-end check that each application runs as an independent process.

The other tests call the apps in-process. This one starts every application
with ``python -m <module>`` exactly as a developer would, on a free port, and
talks to it over real TCP.
"""

import json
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


def _wait_for_health(url: str, process: subprocess.Popen[bytes], log: Path) -> httpx.Response:
    deadline = time.monotonic() + STARTUP_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        if process.poll() is not None:
            pytest.fail(f"Process exited early with code {process.returncode}:\n{log.read_text(errors='replace')}")
        try:
            return httpx.get(url, timeout=1.0)
        except httpx.TransportError:
            time.sleep(0.2)
    pytest.fail(f"{url} did not respond within {STARTUP_TIMEOUT_SECONDS}s")


@pytest.mark.integration
def test_all_applications_run_as_independent_processes(tmp_path: Path) -> None:
    ports = {module: _free_port() for module, _, _ in APPLICATIONS}
    gateway_port = ports["gateway.main"]
    upstreams = {
        "user-service": ("/api/users", ports["services.user_service.main"], "users"),
        "product-service": ("/api/products", ports["services.product_service.main"], "products"),
        "notification-service": ("/api/notifications", ports["services.notification_service.main"], "notifications"),
    }
    # Point the gateway's routes at the services' free ports.
    gateway_routes = json.dumps(
        [
            {"name": name, "prefix": prefix, "upstream_url": f"http://127.0.0.1:{port}/{path}"}
            for name, (prefix, port, path) in upstreams.items()
        ]
    )

    processes: list[subprocess.Popen[bytes]] = []
    endpoints: list[tuple[str, str]] = []
    logs: list[Path] = []
    try:
        for module, prefix, service_name in APPLICATIONS:
            env = {**os.environ, f"{prefix}PORT": str(ports[module]), f"{prefix}ENVIRONMENT": "testing"}
            if module == "gateway.main":
                env["GATEWAY_SERVICES"] = gateway_routes
                env["GATEWAY_JWT_SECRET_KEY"] = "integration-test-signing-key-0123456789"
                env["GATEWAY_BOOTSTRAP_ADMIN_USERNAME"] = "root"
                env["GATEWAY_BOOTSTRAP_ADMIN_PASSWORD"] = "integration-pass-01"
            # Output goes to a file, never to an undrained PIPE: once a pipe's
            # buffer fills, the child's next log write blocks, and in an async
            # server that freezes the whole event loop (this happened).
            log = tmp_path / f"{module}.log"
            logs.append(log)
            processes.append(
                subprocess.Popen(
                    [sys.executable, "-m", module],
                    cwd=PROJECT_ROOT,
                    env=env,
                    stdout=log.open("wb"),
                    stderr=subprocess.STDOUT,
                )
            )
            endpoints.append((f"http://127.0.0.1:{ports[module]}/health", service_name))

        for process, (url, service_name), log in zip(processes, endpoints, logs, strict=True):
            response = _wait_for_health(url, process, log)
            assert response.status_code == 200
            assert response.json()["service"] == service_name
            assert response.json()["environment"] == "testing"

        # Routing over real TCP: client -> gateway -> each service, authenticated.
        gateway = f"http://127.0.0.1:{gateway_port}"
        assert httpx.get(f"{gateway}/api/users").status_code == 401  # anonymous
        token = httpx.post(
            f"{gateway}/auth/token", json={"username": "root", "password": "integration-pass-01"}
        ).json()["access_token"]
        auth = {"Authorization": f"Bearer {token}"}
        created = httpx.post(
            f"{gateway}/api/users", json={"username": "carol", "email": "carol@example.com"}, headers=auth
        )
        assert created.status_code == 201
        assert httpx.get(f"{gateway}/api/users/{created.json()['id']}", headers=auth).json()["username"] == "carol"
        assert httpx.get(f"{gateway}/api/products", params={"in_stock": "true"}, headers=auth).status_code == 200
        assert httpx.get(f"{gateway}/api/notifications", headers=auth).status_code == 200

        # Independence: stopping the user service leaves everything else serving,
        # and the gateway reports the outage as 502 instead of hanging or crashing.
        processes[1].terminate()
        processes[1].wait(timeout=10)
        for url, _ in endpoints[:1] + endpoints[2:]:
            assert httpx.get(url, timeout=2.0).status_code == 200
        outage = httpx.get(f"{gateway}/api/users", headers=auth, timeout=10.0)
        assert outage.status_code == 502
        assert outage.json()["error"]["message"] == "Service 'user-service' is unavailable"
        assert httpx.get(f"{gateway}/api/products", headers=auth).status_code == 200
    finally:
        for process in processes:
            if process.poll() is None:
                process.terminate()
        for process in processes:
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
