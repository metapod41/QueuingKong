"""Shared fixtures.

Every fixture builds a fresh application with explicit settings and
``_env_file=None``, so tests never depend on a developer's local ``.env`` and
never share in-memory state with each other.
"""

import contextlib
import os
import socket
from collections.abc import Callable, Iterator
from contextlib import ExitStack

import fakeredis
import httpx
import pytest
from redis.asyncio import Redis
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pwdlib.hashers.argon2 import Argon2Hasher

from gateway.config import GatewaySettings
from job_queue.config import QueueSettings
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


# --- Gateway auth test defaults ------------------------------------------------

TEST_JWT_SECRET = "test-signing-key-" + "x" * 32
ADMIN_USERNAME = "admin"
ADMIN_PASSWORD = "gateway-root-pass-1"
# Argon2 with production parameters costs ~80 ms and 64 MiB per hash; tests
# use minimal parameters so the suite stays fast. Never use these in production.
FAST_HASHER = Argon2Hasher(time_cost=1, memory_cost=1024, parallelism=1)


def gateway_settings(**overrides) -> GatewaySettings:
    defaults = {
        "environment": "testing",
        # Background probes would show up in recording upstreams; tests that
        # need them enable health checks explicitly.
        "health_check_enabled": False,
        "jwt_secret_key": TEST_JWT_SECRET,
        "bootstrap_admin_username": ADMIN_USERNAME,
        "bootstrap_admin_password": ADMIN_PASSWORD,
    }
    return GatewaySettings(_env_file=None, **(defaults | overrides))


def login(client: TestClient, username: str, password: str, headers: dict | None = None) -> dict[str, str]:
    """Return an Authorization header for the given account."""
    response = client.post("/auth/token", json={"username": username, "password": password}, headers=headers)
    assert response.status_code == 200, response.text
    return {"Authorization": f"Bearer {response.json()['access_token']}"}


def fake_redis() -> fakeredis.FakeAsyncRedis:
    """An isolated in-process Redis (Lua scripting included) for one test."""
    return fakeredis.FakeAsyncRedis(server=fakeredis.FakeServer())


def build_test_gateway(
    transport: httpx.AsyncBaseTransport | None = None,
    *,
    redis_client=None,
    clock=None,
    database_engine=None,
    queue_settings: QueueSettings | None = None,
    queue_redis_client=None,
    task_registry=None,
    **overrides,
) -> FastAPI:
    return build_gateway(
        gateway_settings(**overrides),
        upstream_transport=transport,
        password_hasher=FAST_HASHER,
        redis_client=redis_client or fake_redis(),
        clock=clock,
        database_engine=database_engine,
        queue_settings=queue_settings or QueueSettings(_env_file=None),
        queue_redis_client=queue_redis_client or fake_redis(),
        task_registry=task_registry,
    )


@pytest.fixture
def gateway_app() -> FastAPI:
    return build_test_gateway()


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


@pytest.fixture
def service_apps(user_app: FastAPI, product_app: FastAPI, notification_app: FastAPI) -> dict[str, FastAPI]:
    """The three services, keyed by the address the default routes point at."""
    return {"127.0.0.1:8001": user_app, "127.0.0.1:8002": product_app, "127.0.0.1:8003": notification_app}


def _admin_client(app: FastAPI) -> Iterator[TestClient]:
    with TestClient(app) as client:
        client.headers.update(login(client, ADMIN_USERNAME, ADMIN_PASSWORD))
        yield client


@pytest.fixture
def proxied_gateway(service_apps: dict[str, FastAPI]) -> Iterator[TestClient]:
    """Gateway -> real service apps in-process. Sends admin credentials by default."""
    yield from _admin_client(build_test_gateway(HostRoutingTransport(service_apps)))


@pytest.fixture
def recorder() -> RecordingTransport:
    return RecordingTransport()


@pytest.fixture
def mocked_gateway(recorder: RecordingTransport) -> Iterator[TestClient]:
    """Gateway -> recording mock upstream. Sends admin credentials by default."""
    yield from _admin_client(build_test_gateway(recorder))


@pytest.fixture
def make_recorder() -> type[RecordingTransport]:
    return RecordingTransport


@pytest.fixture
def make_gateway() -> Iterator[Callable[..., TestClient]]:
    """Factory: ``make_gateway(transport, **settings_overrides)`` -> started TestClient.

    The client sends admin credentials unless ``as_admin=False``.
    """
    with ExitStack() as stack:

        def factory(
            transport: httpx.AsyncBaseTransport | None = None,
            *,
            raise_server_exceptions: bool = True,
            as_admin: bool = True,
            **overrides,
        ) -> TestClient:
            app = build_test_gateway(transport, **overrides)
            client = stack.enter_context(TestClient(app, raise_server_exceptions=raise_server_exceptions))
            if as_admin:
                client.headers.update(login(client, ADMIN_USERNAME, ADMIN_PASSWORD))
            return client

        yield factory


@pytest.fixture
def make_routing_transport() -> type[HostRoutingTransport]:
    return HostRoutingTransport


# --- Fake or real Redis -------------------------------------------------------------
# Tests using the `redis` fixture run twice: against fakeredis and against a real
# Redis (marked `redis`; skipped when none is reachable). They use database 15
# and unique keys, so they never touch other data.

REAL_REDIS_URL = os.environ.get("QK_TEST_REDIS_URL", "redis://127.0.0.1:6379/15")


def _real_redis_reachable() -> bool:
    from urllib.parse import urlsplit

    parts = urlsplit(REAL_REDIS_URL)
    try:
        with socket.create_connection((parts.hostname, parts.port or 6379), timeout=0.3):
            return True
    except OSError:
        return False


REAL_REDIS = _real_redis_reachable()


@pytest.fixture(params=["fake", pytest.param("real", marks=pytest.mark.redis)])
async def redis(request):
    if request.param == "fake":
        client = fakeredis.FakeAsyncRedis(server=fakeredis.FakeServer())
        yield client
        await client.aclose()
        return
    if not REAL_REDIS:
        pytest.skip(f"no Redis at {REAL_REDIS_URL}")
    client = Redis.from_url(REAL_REDIS_URL)
    yield client
    await client.aclose()


# --- SQLite or real PostgreSQL --------------------------------------------------------
# Tests using `db_engine` run against SQLite and, when reachable, PostgreSQL
# (marked `postgres`). Every test gets an empty schema built by the real Alembic
# migrations, so the migrations themselves are exercised on both databases.

POSTGRES_ADMIN_URL = os.environ.get(
    "QK_TEST_POSTGRES_URL", "postgresql+asyncpg://queuingkong:dev-only-password@127.0.0.1:5432/queuingkong"
)
POSTGRES_TEST_DB = "queuingkong_test"


def _postgres_reachable() -> bool:
    from urllib.parse import urlsplit

    parts = urlsplit(POSTGRES_ADMIN_URL)
    try:
        with socket.create_connection((parts.hostname, parts.port or 5432), timeout=0.3):
            return True
    except OSError:
        return False


POSTGRES = _postgres_reachable()


async def _ensure_postgres_test_database() -> str:
    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import create_async_engine

    admin = create_async_engine(POSTGRES_ADMIN_URL, isolation_level="AUTOCOMMIT")
    async with admin.connect() as connection:
        exists = await connection.scalar(text("SELECT 1 FROM pg_database WHERE datname = :n"), {"n": POSTGRES_TEST_DB})
        if not exists:
            await connection.execute(text(f'CREATE DATABASE "{POSTGRES_TEST_DB}"'))
    await admin.dispose()
    return POSTGRES_ADMIN_URL.rsplit("/", 1)[0] + "/" + POSTGRES_TEST_DB


@contextlib.asynccontextmanager
async def migrated_engine(kind: str, tmp_path):
    """An engine on an empty schema built by the real migrations; cleaned up afterwards."""
    from database.engine import create_database_engine
    from database.migrate import downgrade, upgrade

    if kind == "sqlite":
        engine = create_database_engine(f"sqlite+aiosqlite:///{tmp_path / 'test.db'}")
    else:
        if not POSTGRES:
            pytest.skip("no PostgreSQL reachable")
        engine = create_database_engine(await _ensure_postgres_test_database())
        await downgrade(engine)  # start clean even if a previous run was interrupted
    await upgrade(engine)
    try:
        yield engine
    finally:
        if kind == "postgres":
            await downgrade(engine)
        await engine.dispose()


@pytest.fixture(params=["sqlite", pytest.param("postgres", marks=pytest.mark.postgres)])
async def db_engine(request, tmp_path):
    async with migrated_engine(request.param, tmp_path) as engine:
        yield engine


@pytest.fixture
async def pg_engine(tmp_path):
    """PostgreSQL only (row locks, real concurrency)."""
    async with migrated_engine("postgres", tmp_path) as engine:
        yield engine
