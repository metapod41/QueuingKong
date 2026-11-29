"""Shared fixtures.

Every fixture builds a fresh application with explicit settings and
``_env_file=None``, so tests never depend on a developer's local ``.env`` and
never share in-memory state with each other.
"""

from collections.abc import Iterator

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from gateway.config import GatewaySettings
from gateway.main import build_app as build_gateway
from services.notification_service.config import NotificationServiceSettings
from services.notification_service.main import build_app as build_notification_service
from services.product_service.config import ProductServiceSettings
from services.product_service.main import build_app as build_product_service
from services.user_service.config import UserServiceSettings
from services.user_service.main import build_app as build_user_service


def _client(app: FastAPI) -> Iterator[TestClient]:
    # The context manager runs the app's lifespan (startup/shutdown).
    with TestClient(app) as client:
        yield client


@pytest.fixture
def gateway_app() -> FastAPI:
    return build_gateway(GatewaySettings(_env_file=None, environment="testing"))


@pytest.fixture
def user_app() -> FastAPI:
    return build_user_service(UserServiceSettings(_env_file=None, environment="testing", seed_demo_data=False))


@pytest.fixture
def product_app() -> FastAPI:
    return build_product_service(
        ProductServiceSettings(_env_file=None, environment="testing", seed_demo_data=False)
    )


@pytest.fixture
def notification_app() -> FastAPI:
    return build_notification_service(NotificationServiceSettings(_env_file=None, environment="testing"))


@pytest.fixture
def gateway_client(gateway_app: FastAPI) -> Iterator[TestClient]:
    yield from _client(gateway_app)


@pytest.fixture
def user_client(user_app: FastAPI) -> Iterator[TestClient]:
    yield from _client(user_app)


@pytest.fixture
def product_client(product_app: FastAPI) -> Iterator[TestClient]:
    yield from _client(product_app)


@pytest.fixture
def notification_client(notification_app: FastAPI) -> Iterator[TestClient]:
    yield from _client(notification_app)
