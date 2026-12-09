"""Repository contract: in-memory, SQLite and PostgreSQL must behave identically."""

import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from conftest import migrated_engine
from database.engine import create_session_factory
from gateway.auth.models import ApiKeyRecord, Role, UserRecord
from gateway.auth.repository import (
    DuplicateUsernameError,
    InMemoryApiKeyRepository,
    InMemoryUserRepository,
    LastAdminError,
    UserNotFoundError,
)
from gateway.auth.sql_repository import SqlApiKeyRepository, SqlUserRepository
from gateway.routing.models import ServiceRoute
from gateway.routing.registry import RouteConflictError, RouteNotFoundError
from gateway.routing.store import InMemoryRouteStore, SqlRouteStore
from gateway.usage.recorder import InMemoryUsageStore, SqlUsageStore, UsageRecord

NOW = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)


@pytest.fixture(params=["memory", "sqlite", pytest.param("postgres", marks=pytest.mark.postgres)])
async def repos(request, tmp_path):
    """(users, api_keys, routes, usage) for each backend; the same tests must pass on all three."""
    if request.param == "memory":
        yield InMemoryUserRepository(), InMemoryApiKeyRepository(), InMemoryRouteStore(), InMemoryUsageStore()
        return
    async with migrated_engine(request.param, tmp_path) as engine:
        sessions = create_session_factory(engine)
        yield (SqlUserRepository(sessions), SqlApiKeyRepository(sessions), SqlRouteStore(sessions),
               SqlUsageStore(sessions))


def user(name: str = "alice", *roles: Role, disabled: bool = False) -> UserRecord:
    return UserRecord(id=uuid4(), username=name, password_hash="$argon2id$x", roles=frozenset(roles or {Role.USER}),
                      created_at=NOW, disabled=disabled)


def key(owner: UserRecord, key_id: str = "0123456789ab", **extra) -> ApiKeyRecord:
    fields = {"key_id": key_id, "secret_hash": "a" * 64, "owner_id": owner.id, "name": "ci",
              "roles": frozenset({Role.USER}), "created_at": NOW} | extra
    return ApiKeyRecord(**fields)


# --- Users ----------------------------------------------------------------------------------


async def test_create_and_read_users(repos) -> None:
    users = repos[0]
    alice = await users.create(user("alice", Role.ADMIN, Role.USER))

    assert await users.get(alice.id) == alice
    assert await users.get_by_username("ALICE") == alice
    assert await users.get(uuid4()) is None
    assert await users.get_by_username("nobody") is None


async def test_duplicate_usernames_are_rejected(repos) -> None:
    users = repos[0]
    await users.create(user("alice"))
    with pytest.raises(DuplicateUsernameError):
        await users.create(user("alice"))


async def test_list_is_sorted(repos) -> None:
    users = repos[0]
    for name in ("carol", "alice", "bob"):
        await users.create(user(name))
    assert [u.username for u in await users.list()] == ["alice", "bob", "carol"]


async def test_returned_records_are_copies(repos) -> None:
    users = repos[0]
    alice = await users.create(user("alice"))
    fetched = await users.get(alice.id)
    fetched.disabled = True  # changing a returned record changes nothing stored
    assert (await users.get(alice.id)).disabled is False


async def test_update_roles_and_disabled(repos) -> None:
    users = repos[0]
    await users.create(user("root", Role.ADMIN))
    alice = await users.create(user("alice"))

    updated = await users.update("alice", roles=frozenset({Role.ADMIN, Role.USER}), disabled=None)
    assert updated.roles == {Role.ADMIN, Role.USER}
    assert (await users.get(alice.id)).roles == {Role.ADMIN, Role.USER}

    await users.update("ALICE", roles=frozenset({Role.USER}), disabled=True)
    stored = await users.get(alice.id)
    assert stored.roles == {Role.USER} and stored.disabled


async def test_update_unknown_user(repos) -> None:
    with pytest.raises(UserNotFoundError):
        await repos[0].update("ghost", roles=None, disabled=True)


@pytest.mark.parametrize("change", [{"roles": frozenset({Role.USER}), "disabled": None},
                                    {"roles": None, "disabled": True}])
async def test_last_active_admin_is_protected(repos, change) -> None:
    users = repos[0]
    await users.create(user("root", Role.ADMIN))
    await users.create(user("former", Role.ADMIN, disabled=True))  # disabled admins don't count
    with pytest.raises(LastAdminError):
        await users.update("root", **change)


async def test_admin_can_be_removed_while_another_remains(repos) -> None:
    users = repos[0]
    await users.create(user("root", Role.ADMIN))
    await users.create(user("ops", Role.ADMIN))
    assert (await users.update("root", roles=frozenset({Role.USER}), disabled=None)).roles == {Role.USER}


# --- API keys ------------------------------------------------------------------------------------


async def test_api_key_lifecycle(repos) -> None:
    users, keys = repos[0], repos[1]
    owner = await users.create(user("alice"))
    record = key(owner, expires_at=NOW + timedelta(days=30), roles=frozenset({Role.USER}))
    await keys.add(record)

    assert await keys.get(record.key_id) == record
    assert await keys.get("ffffffffffff") is None

    await keys.touch(record.key_id, NOW + timedelta(minutes=5))
    assert (await keys.get(record.key_id)).last_used_at == NOW + timedelta(minutes=5)

    first = await keys.revoke(record.key_id, NOW + timedelta(hours=1))
    second = await keys.revoke(record.key_id, NOW + timedelta(hours=2))
    assert first.revoked_at == second.revoked_at == NOW + timedelta(hours=1)  # idempotent
    assert await keys.revoke("ffffffffffff", NOW) is None


async def test_keys_listed_per_owner_oldest_first(repos) -> None:
    users, keys = repos[0], repos[1]
    alice, bob = await users.create(user("alice")), await users.create(user("bob"))
    await keys.add(key(alice, "aaaaaaaaaaa2", created_at=NOW + timedelta(seconds=2)))
    await keys.add(key(alice, "aaaaaaaaaaa1", created_at=NOW + timedelta(seconds=1)))
    await keys.add(key(bob, "bbbbbbbbbbbb"))

    assert [k.key_id for k in await keys.list_for_owner(alice.id)] == ["aaaaaaaaaaa1", "aaaaaaaaaaa2"]
    assert await keys.list_for_owner(uuid4()) == []


async def test_duplicate_key_ids_are_rejected(repos) -> None:
    users, keys = repos[0], repos[1]
    owner = await users.create(user("alice"))
    await keys.add(key(owner))
    with pytest.raises(ValueError):
        await keys.add(key(owner))


# --- Route store ------------------------------------------------------------------------------------

A = ServiceRoute(name="a", prefix="/a", upstream_url="http://a:1")
B = ServiceRoute(name="b", prefix="/b", instances=[{"url": "http://b1:1"}, {"url": "http://b2:1", "weight": 3}],
                 load_balancing="weighted_round_robin", retry={"attempts": 3})


async def test_seed_only_once(repos) -> None:
    routes = repos[2]
    assert await routes.seed_if_empty([A, B])
    assert not await routes.seed_if_empty([ServiceRoute(name="c", prefix="/c", upstream_url="http://c:1")])
    revision, loaded = await routes.load()
    assert sorted(r.name for r in loaded) == ["a", "b"]
    assert revision == await routes.revision() >= 1


async def test_routes_round_trip_with_all_their_settings(repos) -> None:
    routes = repos[2]
    await routes.create(B)
    _, [loaded] = await routes.load()
    assert loaded == B


async def test_route_conflicts(repos) -> None:
    routes = repos[2]
    await routes.create(A)
    with pytest.raises(RouteConflictError):
        await routes.create(A)  # same name
    with pytest.raises(RouteConflictError, match="Prefix"):
        await routes.create(ServiceRoute(name="other", prefix="/a", upstream_url="http://x:1"))
    await routes.create(B)
    with pytest.raises(RouteConflictError, match="Prefix"):
        await routes.put(B.model_copy(update={"prefix": "/a"}))


async def test_every_change_bumps_the_revision(repos) -> None:
    routes = repos[2]
    revisions = [await routes.revision()]
    await routes.create(A)
    revisions.append(await routes.revision())
    await routes.put(ServiceRoute(name="a", prefix="/a2", upstream_url="http://a:2"))
    revisions.append(await routes.revision())
    await routes.delete("a")
    revisions.append(await routes.revision())
    assert revisions == sorted(set(revisions))  # strictly increasing
    with pytest.raises(RouteNotFoundError):
        await routes.delete("a")


# --- Usage ----------------------------------------------------------------------------------------


async def test_usage_rows_are_stored(repos) -> None:
    usage = repos[3]
    records = [UsageRecord(NOW, "a", "GET", f"/a/{i}", 200, i) for i in range(250)]
    await usage.insert_many(records)
    if isinstance(usage, InMemoryUsageStore):
        assert len(usage.records) == 250
        return
    from sqlalchemy import func, select

    from database.models import ApiUsageRow

    async with usage._sessions() as session:
        assert await session.scalar(select(func.count()).select_from(ApiUsageRow)) == 250


# --- PostgreSQL concurrency ---------------------------------------------------------------------------


@pytest.mark.postgres
async def test_concurrent_demotions_never_remove_every_admin(pg_engine) -> None:
    """Two admins demote each other at the same instant: row locks let exactly one win."""
    users = SqlUserRepository(create_session_factory(pg_engine))
    await users.create(user("ann", Role.ADMIN))
    await users.create(user("ben", Role.ADMIN))

    results = await asyncio.gather(
        users.update("ann", roles=frozenset({Role.USER}), disabled=None),
        users.update("ben", roles=frozenset({Role.USER}), disabled=None),
        return_exceptions=True,
    )

    assert sorted(type(r).__name__ for r in results) == ["LastAdminError", "UserRecord"]
    admins = [u for u in await users.list() if Role.ADMIN in u.roles]
    assert len(admins) == 1


@pytest.mark.postgres
async def test_concurrent_signups_for_one_name(pg_engine) -> None:
    users = SqlUserRepository(create_session_factory(pg_engine))
    results = await asyncio.gather(*(users.create(user("racer")) for _ in range(10)), return_exceptions=True)
    assert sum(isinstance(r, UserRecord) for r in results) == 1
    assert sum(isinstance(r, DuplicateUsernameError) for r in results) == 9


def test_user_record_copy_helper() -> None:
    original = user("x")
    assert replace(original) == original and replace(original) is not original
