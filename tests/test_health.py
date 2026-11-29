from datetime import datetime

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from core import __version__
from core.app_factory import create_app
from gateway.config import GatewaySettings

APP_FIXTURES = {
    "gateway_app": "gateway",
    "user_app": "user-service",
    "product_app": "product-service",
    "notification_app": "notification-service",
}


@pytest.mark.parametrize(("fixture_name", "service_name"), APP_FIXTURES.items())
def test_every_application_reports_liveness(request: pytest.FixtureRequest, fixture_name, service_name) -> None:
    app: FastAPI = request.getfixturevalue(fixture_name)
    with TestClient(app) as client:
        response = client.get("/health")

    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ok"
    assert body["service"] == service_name
    assert body["version"] == __version__
    assert body["environment"] == "testing"
    assert body["uptime_seconds"] >= 0
    datetime.fromisoformat(body["timestamp"])


@pytest.mark.parametrize("fixture_name", APP_FIXTURES)
def test_readiness_without_checks_is_ready(request: pytest.FixtureRequest, fixture_name) -> None:
    app: FastAPI = request.getfixturevalue(fixture_name)
    with TestClient(app) as client:
        response = client.get("/health/ready")

    assert response.status_code == 200
    assert response.json()["status"] == "ready"
    assert response.json()["checks"] == {}


def _app_with_checks(**checks) -> FastAPI:
    return create_app(GatewaySettings(_env_file=None), title="test", readiness_checks=checks)


async def _passes() -> bool:
    return True


async def _fails() -> bool:
    return False


async def _raises() -> bool:
    raise ConnectionError("database unreachable")


def test_readiness_reports_each_check() -> None:
    with TestClient(_app_with_checks(cache=_passes, database=_passes)) as client:
        response = client.get("/health/ready")

    assert response.status_code == 200
    assert response.json()["checks"] == {"cache": True, "database": True}


def test_readiness_is_503_when_any_check_fails() -> None:
    with TestClient(_app_with_checks(cache=_passes, database=_fails)) as client:
        response = client.get("/health/ready")

    assert response.status_code == 503
    assert response.json()["status"] == "not_ready"
    assert response.json()["checks"] == {"cache": True, "database": False}


def test_readiness_treats_a_raising_check_as_failed() -> None:
    with TestClient(_app_with_checks(database=_raises)) as client:
        response = client.get("/health/ready")

    assert response.status_code == 503
    assert response.json()["checks"] == {"database": False}
    assert "unreachable" not in response.text  # exception details are not exposed


async def test_health_over_asgi_transport(gateway_app: FastAPI) -> None:
    """The same endpoint exercised with a fully async client."""
    transport = httpx.ASGITransport(app=gateway_app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.get("/health")

    assert response.status_code == 200
    assert response.json()["service"] == "gateway"
