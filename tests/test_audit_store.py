"""Audit store contract: in-memory, SQLite and PostgreSQL behave identically."""

from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from conftest import migrated_engine
from database.engine import create_session_factory
from gateway.audit.log import AuditEvent, AuditQuery, InMemoryAuditStore, SqlAuditStore

T0 = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)
ADMIN = uuid4()


@pytest.fixture(params=["memory", "sqlite", pytest.param("postgres", marks=pytest.mark.postgres)])
async def store(request, tmp_path):
    if request.param == "memory":
        yield InMemoryAuditStore()
        return
    async with migrated_engine(request.param, tmp_path) as engine:
        yield SqlAuditStore(create_session_factory(engine))


def _event(minutes: int, action: str, **fields) -> AuditEvent:
    return AuditEvent(occurred_at=T0 + timedelta(minutes=minutes), action=action, **fields)


EVENTS = [
    _event(0, "auth.login", actor_username="alice", outcome="failure", details={"reason": "AuthenticationError"}),
    _event(1, "auth.login", actor_username="alice"),
    _event(2, "user.update", actor_user_id=ADMIN, actor_username="admin", target_type="user", target_id="u-1",
           details={"disabled": True, "roles": ["user"]}, client_ip="203.0.113.7", request_id="r" * 32,
           correlation_id="ticket-7"),
    _event(3, "user.create", actor_user_id=ADMIN, actor_username="admin", target_type="user", target_id="u-2"),
    _event(4, "service.delete", actor_user_id=ADMIN, target_type="service", target_id="extra"),
    _event(90, "auth.login", actor_username="bob"),  # outside the window used below
]
WINDOW = {"since": T0, "until": T0 + timedelta(hours=1)}


async def _seeded(store):
    for event in EVENTS:
        await store.append(event)
    return store


async def _actions(store, **query) -> list[str]:
    return [e.action for e in (await store.query(AuditQuery(**(WINDOW | query)))).items]


async def test_events_round_trip_newest_first(store) -> None:
    await _seeded(store)
    page = await store.query(AuditQuery(**WINDOW))
    assert [e.action for e in page.items] == ["service.delete", "user.create", "user.update", "auth.login", "auth.login"]
    update = page.items[2]
    assert update.actor_user_id == ADMIN and update.details == {"disabled": True, "roles": ["user"]}
    assert (update.client_ip, update.request_id, update.correlation_id) == ("203.0.113.7", "r" * 32, "ticket-7")
    assert update.occurred_at == T0 + timedelta(minutes=2)
    assert page.next_before_id is None


async def test_filters(store) -> None:
    await _seeded(store)
    assert await _actions(store, action="user.") == ["user.create", "user.update"]  # prefix
    assert await _actions(store, action="user") == []  # exact: no such action
    assert await _actions(store, action="auth.login", outcome="failure") == ["auth.login"]
    assert await _actions(store, actor_user_id=ADMIN) == ["service.delete", "user.create", "user.update"]
    assert await _actions(store, target_type="user", target_id="u-1") == ["user.update"]


async def test_keyset_pages(store) -> None:
    await _seeded(store)
    first = await store.query(AuditQuery(**WINDOW, limit=2))
    second = await store.query(AuditQuery(**WINDOW, limit=2, before_id=first.next_before_id))
    third = await store.query(AuditQuery(**WINDOW, limit=2, before_id=second.next_before_id))
    actions = [e.action for page in (first, second, third) for e in page.items]
    assert actions == ["service.delete", "user.create", "user.update", "auth.login", "auth.login"]
    assert third.next_before_id is None
