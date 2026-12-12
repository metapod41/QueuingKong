"""Analytics contract: in-memory, SQLite and PostgreSQL must give identical answers.

One small, hand-checked dataset; every expected number below was worked out by
hand, so a wrong aggregation fails loudly rather than agreeing with itself.
"""

from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from conftest import migrated_engine
from database.engine import create_session_factory
from gateway.analytics.endpoints import endpoint_template
from gateway.analytics.models import HistoryQuery, UsageFilter, nearest_rank
from gateway.analytics.store import InMemoryAnalytics, SqlAnalytics
from gateway.auth.models import Role, UserRecord
from gateway.auth.repository import InMemoryUserRepository
from gateway.auth.sql_repository import SqlUserRepository
from gateway.usage.recorder import InMemoryUsageStore, SqlUsageStore, UsageRecord

T0 = datetime(2026, 12, 1, 10, 0, tzinfo=UTC)
WINDOW = UsageFilter(since=T0, until=T0 + timedelta(hours=4))
USERS, PRODUCTS = "user-service", "product-service"


def _user(name: str) -> UserRecord:
    return UserRecord(id=uuid4(), username=name, password_hash="$argon2id$x", roles=frozenset({Role.USER}),
                      created_at=T0)


ALICE, BOB = _user("alice"), _user("bob")


def _row(minutes, route, method, path, status, ms, user=None, code=None, correlation=None) -> UsageRecord:
    return UsageRecord(
        occurred_at=T0 + timedelta(minutes=minutes), route_name=route, method=method, path=path,
        status_code=status, duration_ms=ms, user_id=user.id if user else None, endpoint=endpoint_template(path),
        error_code=code, request_id=uuid4().hex, correlation_id=correlation,
    )


ROWS = [
    _row(-60, USERS, "GET", "/api/users/1", 200, 999, ALICE),  # before the window: excluded everywhere
    _row(0, USERS, "GET", "/api/users/1", 200, 10, ALICE, correlation="flow-1"),
    _row(1, USERS, "GET", "/api/users/2", 200, 20, ALICE, correlation="flow-1"),
    _row(2, USERS, "GET", "/api/users/3", 404, 30, BOB),
    _row(3, USERS, "POST", "/api/users", 201, 40, ALICE),
    _row(61, PRODUCTS, "GET", "/api/products/9", 500, 50, None, "upstream_error"),
    _row(62, PRODUCTS, "GET", "/api/products/9", 502, 60, BOB, "upstream_connect_error"),
    _row(63, PRODUCTS, "GET", "/api/products", 429, 5, BOB, "rate_limited"),
    _row(64, PRODUCTS, "GET", "/api/products", 200, 100),
    _row(200, USERS, "GET", "/api/users/4", 200, 70, ALICE),
]


@pytest.fixture(params=["memory", "sqlite", pytest.param("postgres", marks=pytest.mark.postgres)])
async def analytics(request, tmp_path):
    if request.param == "memory":
        users, usage = InMemoryUserRepository(), InMemoryUsageStore()
        for u in (ALICE, BOB):
            await users.create(u)
        await usage.insert_many(ROWS)
        yield InMemoryAnalytics(usage, users)
        return
    async with migrated_engine(request.param, tmp_path) as engine:
        sessions = create_session_factory(engine)
        users = SqlUserRepository(sessions)
        for u in (ALICE, BOB):
            await users.create(u)
        await SqlUsageStore(sessions).insert_many(ROWS)
        yield SqlAnalytics(sessions)


def test_nearest_rank_percentiles() -> None:
    values = list(range(1, 101))
    assert [nearest_rank(values, p) for p in (50, 95, 99)] == [50, 95, 99]
    assert nearest_rank([7], 99) == 7
    assert nearest_rank([], 50) is None
    assert nearest_rank([1, 2, 3, 4], 50) == 2  # ceil(0.5 * 4) = 2nd value


@pytest.mark.parametrize(
    ("path", "template"),
    [
        ("/api/users/42", "/api/users/{id}"),
        ("/api/users/550e8400-e29b-41d4-a716-446655440000/orders", "/api/users/{id}/orders"),
        ("/api/files/5f2b8c9d1e3a4b6c", "/api/files/{id}"),
        ("/api/x/01HZX3V9K2N8Q4R5S6T7U8V9W0", "/api/x/{id}"),
        ("/api/products/v2/items", "/api/products/v2/items"),
        ("/api/users/me", "/api/users/me"),
        ("/api/users", "/api/users"),
    ],
)
def test_endpoint_templates_collapse_identifiers(path, template) -> None:
    assert endpoint_template(path) == template


async def test_summary(analytics) -> None:
    summary = await analytics.summary(WINDOW)
    # durations in the window, sorted: 5 10 20 30 40 50 60 70 100 (n = 9)
    assert summary.requests == 9
    assert summary.successful == 5
    assert summary.client_errors == 2
    assert summary.server_errors == 2
    assert summary.error_rate == round(2 / 9, 4)
    assert summary.avg_ms == round(385 / 9, 2)
    assert (summary.p50_ms, summary.p95_ms, summary.p99_ms, summary.max_ms) == (40, 100, 100, 100)
    assert summary.distinct_users == 2
    assert summary.distinct_api_keys == 0


async def test_summary_of_an_empty_window(analytics) -> None:
    empty = await analytics.summary(UsageFilter(T0 - timedelta(days=9), T0 - timedelta(days=8)))
    assert empty.requests == 0 and empty.error_rate == 0.0
    assert empty.avg_ms is None and empty.p95_ms is None and empty.max_ms is None


async def test_endpoint_statistics(analytics) -> None:
    rows = [(e.route_name, e.method, e.endpoint, e.requests, e.client_errors, e.server_errors, e.avg_ms, e.p95_ms,
             e.max_ms) for e in await analytics.endpoints(WINDOW, 10)]
    assert rows == [
        (USERS, "GET", "/api/users/{id}", 4, 1, 0, 32.5, 70, 70),
        (PRODUCTS, "GET", "/api/products", 2, 1, 0, 52.5, 100, 100),
        (PRODUCTS, "GET", "/api/products/{id}", 2, 0, 2, 55.0, 60, 60),
        (USERS, "POST", "/api/users", 1, 0, 0, 40.0, 40, 40),
    ]
    assert len(await analytics.endpoints(WINDOW, 2)) == 2


async def test_status_code_distribution(analytics) -> None:
    counts = {s.status_code: s.count for s in await analytics.status_codes(WINDOW)}
    assert counts == {200: 4, 201: 1, 404: 1, 429: 1, 500: 1, 502: 1}


async def test_user_statistics(analytics) -> None:
    alice, bob = await analytics.users(WINDOW, 10)
    assert (alice.username, alice.requests, alice.client_errors, alice.server_errors, alice.avg_ms) == (
        "alice", 4, 0, 0, 35.0)
    assert alice.last_seen == T0 + timedelta(minutes=200)
    assert (bob.username, bob.requests, bob.client_errors, bob.server_errors, bob.rate_limited) == (
        "bob", 3, 2, 1, 1)
    assert bob.avg_ms == round(95 / 3, 2)


async def test_filters_narrow_every_aggregation(analytics) -> None:
    only_bob = UsageFilter(WINDOW.since, WINDOW.until, user_id=BOB.id)
    assert (await analytics.summary(only_bob)).requests == 3
    only_products = UsageFilter(WINDOW.since, WINDOW.until, route_name=PRODUCTS)
    assert {e.endpoint for e in await analytics.endpoints(only_products, 10)} == {"/api/products", "/api/products/{id}"}


async def test_timeseries_fills_quiet_periods_with_zeros(analytics) -> None:
    series = await analytics.timeseries(WINDOW, 3600)
    assert [(b.start, b.requests, b.client_errors, b.server_errors, b.avg_ms) for b in series] == [
        (T0, 4, 1, 0, 25.0),
        (T0 + timedelta(hours=1), 4, 1, 2, 53.75),
        (T0 + timedelta(hours=2), 0, 0, 0, None),
        (T0 + timedelta(hours=3), 1, 0, 0, 70.0),
    ]


async def test_errors_grouped_by_cause(analytics) -> None:
    groups = [(g.error_code, g.status_code, g.route_name, g.count) for g in await analytics.errors(WINDOW, 10)]
    assert groups == [
        ("rate_limited", 429, PRODUCTS, 1),
        ("upstream_error", 500, PRODUCTS, 1),
        ("upstream_connect_error", 502, PRODUCTS, 1),
    ]


async def test_history_pages_newest_first_without_gaps(analytics) -> None:
    seen = []
    cursor = None
    for _ in range(5):
        page = await analytics.history(WINDOW, HistoryQuery(limit=4, before_id=cursor))
        seen += [(e.path, e.status_code) for e in page.items]
        cursor = page.next_before_id
        if cursor is None:
            break
    assert seen == [(r.path, r.status_code) for r in reversed(ROWS[1:])]


async def test_history_filters(analytics) -> None:
    async def statuses(**query) -> list[int]:
        return [e.status_code for e in (await analytics.history(WINDOW, HistoryQuery(**query))).items]

    assert await statuses(errors_only=True) == [429, 502, 500]
    assert await statuses(status_class=2) == [200, 200, 201, 200, 200]
    assert await statuses(status_code=404) == [404]
    assert await statuses(error_code="rate_limited") == [429]
    assert await statuses(correlation_id="flow-1") == [200, 200]
    entry = (await analytics.history(WINDOW, HistoryQuery(status_code=404))).items[0]
    assert await statuses(request_id=entry.request_id) == [404]
    assert entry.endpoint == "/api/users/{id}" and entry.user_id == BOB.id
