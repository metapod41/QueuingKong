"""The gateway on a real database: restarts, multiple instances, usage, outages (SQLite + PostgreSQL)."""

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import func, select
from sqlalchemy.exc import OperationalError

from conftest import ADMIN_PASSWORD, ADMIN_USERNAME, build_test_gateway, login
from database.engine import SchemaOutOfDateError
from database.models import ApiUsageRow
from gateway.routing.models import ServiceRoute

ECHO = ServiceRoute(name="echo", prefix="/api/echo", upstream_url="http://echo:9000", public=True)


def own_engine(db_engine):
    """A separate engine on the same database. asyncpg connections belong to the event
    loop that opened them, and each TestClient runs the app on its own loop, so apps
    must not share a connection pool with pytest's loop (or with each other)."""
    from database.engine import create_database_engine

    return create_database_engine(db_engine.url.render_as_string(hide_password=False), null_pool=True)


@pytest.fixture
def gateway_on(db_engine, make_recorder):
    """Factory: a started gateway app on the shared test database."""
    clients: list[TestClient] = []

    def factory(**overrides) -> TestClient:
        settings = {"services": [ECHO]} | overrides
        app = build_test_gateway(make_recorder(), database_engine=own_engine(db_engine), **settings)
        client = TestClient(app)
        client.__enter__()
        clients.append(client)
        return client

    yield factory
    for client in clients:
        client.__exit__(None, None, None)


def stop(client: TestClient) -> None:
    client.__exit__(None, None, None)


def test_everything_survives_a_restart(gateway_on) -> None:
    first = gateway_on()
    admin = login(first, ADMIN_USERNAME, ADMIN_PASSWORD)
    first.post("/auth/register", json={"username": "dana", "password": "Sunflower-Fields-9"})
    token = login(first, "dana", "Sunflower-Fields-9")
    key = first.post("/auth/api-keys", json={"name": "ci"}, headers=token).json()["api_key"]
    new_route = {"name": "reports", "prefix": "/api/reports", "upstream_url": "http://reports:9000"}
    assert first.post("/admin/services", json=new_route, headers=admin).status_code == 201
    stop(first)

    second = gateway_on()  # a brand-new process, same database
    assert login(second, "dana", "Sunflower-Fields-9")
    assert second.get("/auth/me", headers={"X-API-Key": key}).json()["username"] == "dana"
    names = [s["name"] for s in second.get("/admin/services", headers=login(second, ADMIN_USERNAME, ADMIN_PASSWORD)).json()]
    assert names == ["echo", "reports"]


def test_configured_routes_seed_only_an_empty_database(gateway_on) -> None:
    stop(gateway_on())
    other = ServiceRoute(name="other", prefix="/api/other", upstream_url="http://other:9000")
    second = gateway_on(services=[other])  # different GATEWAY_SERVICES on the next start
    names = [r.name for r in second.app.state.service_registry.list()]
    assert names == ["echo"]  # the database is the source of truth after the first start


def test_route_changes_reach_other_gateway_instances(gateway_on) -> None:
    a, b = gateway_on(), gateway_on()
    admin = login(a, ADMIN_USERNAME, ADMIN_PASSWORD)
    assert b.get("/api/reports").status_code == 404

    a.post("/admin/services", json={"name": "reports", "prefix": "/api/reports",
                                    "upstream_url": "http://reports:9000", "public": True}, headers=admin)
    assert b.portal.call(b.app.state.registry_sync.sync_once) is True  # one poll of the revision
    assert b.get("/api/reports").status_code == 200
    assert b.portal.call(b.app.state.registry_sync.sync_once) is False  # nothing new: no reload


def test_prefix_uniqueness_is_enforced_across_instances(gateway_on) -> None:
    a, b = gateway_on(), gateway_on()
    route = {"name": "one", "prefix": "/api/x", "upstream_url": "http://x:9000"}
    assert a.post("/admin/services", json=route, headers=login(a, ADMIN_USERNAME, ADMIN_PASSWORD)).status_code == 201
    # b hasn't synced yet, but the database rejects the duplicate prefix anyway.
    clash = route | {"name": "two"}
    assert b.post("/admin/services", json=clash, headers=login(b, ADMIN_USERNAME, ADMIN_PASSWORD)).status_code == 409


@pytest.mark.parametrize(("cache_seconds", "still_accepted"), [(0, False), (60, True)])
def test_disabling_a_user_on_another_instance(gateway_on, cache_seconds: float, still_accepted: bool) -> None:
    """The auth cache trades database load for cross-instance staleness (bounded by its TTL)."""
    a = gateway_on()
    b = gateway_on(auth_cache_seconds=cache_seconds)
    a.post("/auth/register", json={"username": "dana", "password": "Sunflower-Fields-9"})
    token = login(a, "dana", "Sunflower-Fields-9")
    assert b.get("/auth/me", headers=token).status_code == 200  # b caches dana

    a.patch("/admin/users/dana", json={"disabled": True}, headers=login(a, ADMIN_USERNAME, ADMIN_PASSWORD))

    assert (b.get("/auth/me", headers=token).status_code == 200) is still_accepted
    assert a.get("/auth/me", headers=token).status_code == 401  # a invalidated its own cache


def test_usage_is_recorded(gateway_on) -> None:
    client = gateway_on(rate_limit_anonymous="2/minute")
    for _ in range(3):
        client.get("/api/echo/items?secret=abc")  # 200, 200, 429
    client.get("/api/echo/items", headers={"Authorization": "Bearer forged"})  # 401
    client.portal.call(client.app.state.usage.flush)

    async def rows():
        async with client.app.state.storage.engine.connect() as connection:
            result = await connection.execute(
                select(ApiUsageRow.status_code, ApiUsageRow.path, ApiUsageRow.route_name).order_by(ApiUsageRow.id))
            return [tuple(r) for r in result]

    recorded = client.portal.call(rows)
    assert [r[0] for r in recorded] == [200, 200, 429, 401]
    assert {r[1] for r in recorded} == {"/api/echo/items"}  # never the query string
    assert {r[2] for r in recorded} == {"echo"}


def test_usage_links_to_the_caller(gateway_on) -> None:
    client = gateway_on()
    client.post("/auth/register", json={"username": "dana", "password": "Sunflower-Fields-9"})
    token = login(client, "dana", "Sunflower-Fields-9")
    client.get("/api/echo", headers=token)
    client.portal.call(client.app.state.usage.flush)

    async def user_ids():
        async with client.app.state.storage.engine.connect() as connection:
            return (await connection.execute(select(ApiUsageRow.user_id))).scalars().all()

    dana = client.portal.call(client.app.state.auth.users.get_by_username, "dana")
    assert client.portal.call(user_ids) == [dana.id]


def test_buffered_usage_is_flushed_at_shutdown(gateway_on) -> None:
    client = gateway_on(usage_flush_interval_seconds=60)  # no periodic flush during the test
    for _ in range(5):
        client.get("/api/echo")
    assert client.app.state.usage.pending == 5
    stop(client)  # shutdown flushes

    checker = gateway_on()

    async def count():
        async with checker.app.state.storage.engine.connect() as connection:
            return await connection.scalar(select(func.count()).select_from(ApiUsageRow))

    assert checker.portal.call(count) == 5


def test_unmigrated_database_stops_startup(tmp_path) -> None:
    from database.engine import create_database_engine

    engine = create_database_engine(f"sqlite+aiosqlite:///{tmp_path / 'empty.db'}")
    app = build_test_gateway(database_engine=engine)
    with pytest.raises(SchemaOutOfDateError):
        with TestClient(app):
            pass


def test_readiness_includes_the_database(gateway_on) -> None:
    body = gateway_on().get("/health/ready").json()
    assert body["checks"] == {"database": True}


def test_database_outage_is_a_503_not_a_500(gateway_on) -> None:
    client = gateway_on()
    token = login(client, ADMIN_USERNAME, ADMIN_PASSWORD)
    client.app.state.auth._user_cache = type(client.app.state.auth._user_cache)(0)  # no cached users

    async def unavailable(*args, **kwargs):
        raise OperationalError("SELECT ...", {}, ConnectionRefusedError("connection refused"))

    client.app.state.auth.users.get = unavailable
    response = client.get("/auth/me", headers=token)
    assert response.status_code == 503
    assert response.headers["retry-after"] == "5"
    assert "connection refused" not in response.text  # no internals leaked


def test_outage_is_recorded_with_the_status_the_client_saw(gateway_on) -> None:
    client = gateway_on()
    token = login(client, ADMIN_USERNAME, ADMIN_PASSWORD)
    client.app.state.auth._user_cache = type(client.app.state.auth._user_cache)(0)

    async def unavailable(*args, **kwargs):
        raise OperationalError("SELECT ...", {}, ConnectionRefusedError("connection refused"))

    original = client.app.state.auth.users.get
    client.app.state.auth.users.get = unavailable
    assert client.get("/api/echo", headers=token).status_code == 503
    client.app.state.auth.users.get = original
    client.portal.call(client.app.state.usage.flush)

    async def statuses():
        async with client.app.state.storage.engine.connect() as connection:
            return (await connection.execute(select(ApiUsageRow.status_code))).scalars().all()

    assert client.portal.call(statuses) == [503]
