"""Shared fixtures.

Every fixture builds a fresh application with explicit settings and
``_env_file=None``, so tests never depend on a developer's local ``.env`` and
never share in-memory state with each other.
"""

from collections.abc import Callable, Iterator
from contextlib import ExitStack

import httpx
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


# --- Upstream doubles for gateway tests -------------------------------------


class HostRoutingTransport(httpx.AsyncBaseTransport):
    """Dispatches upstream requests to in-process ASGI apps by ``host:port``.

    The gateway then talks to the real service applications end to end, with
    no sockets involved.
    """

    def __init__(self, apps: dict[str, FastAPI]) -> None:
        self._transports = {authority: httpx.ASGITransport(app=app) for authority, app in apps.items()}

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        authority = f"{request.url.host}:{request.url.port}"
        transport = self._transports.get(authority)
        if transport is None:
            raise httpx.ConnectError(f"Connection refused: {authority}", request=request)
        return await transport.handle_async_request(request)


class _OnceStream(httpx.AsyncByteStream):
    def __init__(self, body: bytes) -> None:
        self._body = body

    async def __aiter__(self):
        if self._body:
            yield self._body


class RecordingTransport(httpx.AsyncBaseTransport):
    """Records every upstream request and answers with a configurable handler."""

    def __init__(self, handler: Callable[[httpx.Request], httpx.Response] | None = None) -> None:
        self.requests: list[httpx.Request] = []
        self.handler = handler or (lambda request: httpx.Response(200, json={"ok": True}))

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        await request.aread()
        self.requests.append(request)
        response = self.handler(request)
        if isinstance(response.stream, httpx.ByteStream):
            # httpx reads a Response(content=...) eagerly, but real transports
            # return an unread stream. Re-wrap so the proxy can stream it.
            response = httpx.Response(
                response.status_code, headers=response.headers.multi_items(), stream=_OnceStream(response.content)
            )
        return response

    @property
    def last(self) -> httpx.Request:
        return self.requests[-1]


def gateway_settings(**overrides) -> GatewaySettings:
    return GatewaySettings(_env_file=None, environment="testing", **overrides)


@pytest.fixture
def service_apps(user_app: FastAPI, product_app: FastAPI, notification_app: FastAPI) -> dict[str, FastAPI]:
    """The three services, keyed by the address the default routes point at."""
    return {"127.0.0.1:8001": user_app, "127.0.0.1:8002": product_app, "127.0.0.1:8003": notification_app}


@pytest.fixture
def proxied_gateway(service_apps: dict[str, FastAPI]) -> Iterator[TestClient]:
    """Gateway whose upstream traffic reaches the real service apps in-process."""
    app = build_gateway(gateway_settings(), upstream_transport=HostRoutingTransport(service_apps))
    yield from _client(app)


@pytest.fixture
def recorder() -> RecordingTransport:
    return RecordingTransport()


@pytest.fixture
def mocked_gateway(recorder: RecordingTransport) -> Iterator[TestClient]:
    """Gateway whose upstream is a recording mock (default routes)."""
    app = build_gateway(gateway_settings(), upstream_transport=recorder)
    yield from _client(app)


@pytest.fixture
def make_recorder() -> type[RecordingTransport]:
    return RecordingTransport


@pytest.fixture
def make_gateway() -> Iterator[Callable[..., TestClient]]:
    """Factory: ``make_gateway(transport, **settings_overrides)`` -> started TestClient."""
    with ExitStack() as stack:

        def factory(transport: httpx.AsyncBaseTransport, *, raise_server_exceptions: bool = True, **overrides):
            app = build_gateway(gateway_settings(**overrides), upstream_transport=transport)
            return stack.enter_context(TestClient(app, raise_server_exceptions=raise_server_exceptions))

        yield factory


@pytest.fixture
def make_routing_transport() -> type[HostRoutingTransport]:
    return HostRoutingTransport
