"""Aggregation queries over the API usage history.

Two implementations of one interface, checked against each other by a shared
test suite (like the repositories in Brick 7):

* ``SqlAnalytics``: SQL aggregation in the database. Only result rows cross
  the network, never the raw usage rows. Percentiles use window functions
  (``ROW_NUMBER() OVER (PARTITION BY ... ORDER BY duration)``) and pick the
  nearest-rank row, which works unchanged on PostgreSQL and SQLite.
* ``InMemoryAnalytics``: the same results computed in Python over the
  in-memory usage store, for development without a database.

Every query is bounded by a time window, which the ``occurred_at`` indexes
serve; the API caps the window length.
"""

import math
from collections import defaultdict
from datetime import UTC, datetime
from typing import Protocol
from uuid import UUID

from sqlalchemy import BigInteger, ColumnElement, and_, case, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.sql.expression import FunctionElement

from database.models import ApiUsageRow, UserRow
from gateway.analytics.models import (
    EndpointStats,
    ErrorGroup,
    HistoryPage,
    HistoryQuery,
    StatusCount,
    Summary,
    TimeBucket,
    UsageEntry,
    UsageFilter,
    UserStats,
    error_rate,
    nearest_rank,
)
from gateway.auth.repository import UserRepository
from gateway.usage.recorder import InMemoryUsageStore, UsageRecord


class AnalyticsStore(Protocol):
    async def summary(self, f: UsageFilter) -> Summary: ...
    async def endpoints(self, f: UsageFilter, limit: int) -> list[EndpointStats]: ...
    async def status_codes(self, f: UsageFilter) -> list[StatusCount]: ...
    async def users(self, f: UsageFilter, limit: int) -> list[UserStats]: ...
    async def timeseries(self, f: UsageFilter, bucket_seconds: int) -> list[TimeBucket]: ...
    async def errors(self, f: UsageFilter, limit: int) -> list[ErrorGroup]: ...
    async def history(self, f: UsageFilter, query: HistoryQuery) -> HistoryPage: ...


def bucket_starts(f: UsageFilter, bucket_seconds: int) -> list[int]:
    """Every bucket number in the window, so quiet periods show up as zeros, not gaps."""
    first = math.floor(f.since.timestamp() / bucket_seconds)
    last = math.ceil(f.until.timestamp() / bucket_seconds) - 1
    return list(range(first, last + 1))


def bucket_start(bucket: int, bucket_seconds: int) -> datetime:
    return datetime.fromtimestamp(bucket * bucket_seconds, UTC)


def _avg(total: float, count: int) -> float | None:
    return round(total / count, 2) if count else None


# --- In memory ---------------------------------------------------------------------------


class InMemoryAnalytics:
    def __init__(self, usage: InMemoryUsageStore, users: UserRepository) -> None:
        self._usage = usage
        self._users = users

    def _rows(self, f: UsageFilter) -> list[tuple[int, UsageRecord]]:
        return [
            (row_id, r) for row_id, r in self._usage.rows
            if f.since <= r.occurred_at < f.until
            and (f.route_name is None or r.route_name == f.route_name)
            and (f.user_id is None or r.user_id == f.user_id)
            and (f.api_key_id is None or r.api_key_id == f.api_key_id)
        ]

    def _records(self, f: UsageFilter) -> list[UsageRecord]:
        return [r for _, r in self._rows(f)]

    async def summary(self, f: UsageFilter) -> Summary:
        records = self._records(f)
        durations = sorted(r.duration_ms for r in records)
        server = sum(r.status_code >= 500 for r in records)
        return Summary(
            requests=len(records),
            successful=sum(r.status_code < 400 for r in records),
            client_errors=sum(400 <= r.status_code < 500 for r in records),
            server_errors=server,
            error_rate=error_rate(server, len(records)),
            avg_ms=_avg(sum(durations), len(durations)),
            p50_ms=nearest_rank(durations, 50),
            p95_ms=nearest_rank(durations, 95),
            p99_ms=nearest_rank(durations, 99),
            max_ms=durations[-1] if durations else None,
            distinct_users=len({r.user_id for r in records if r.user_id is not None}),
            distinct_api_keys=len({r.api_key_id for r in records if r.api_key_id is not None}),
        )

    async def endpoints(self, f: UsageFilter, limit: int) -> list[EndpointStats]:
        groups: dict[tuple[str, str, str], list[UsageRecord]] = defaultdict(list)
        for r in self._records(f):
            groups[(r.route_name, r.method, r.endpoint or r.path)].append(r)
        stats = []
        for (route_name, method, endpoint), records in groups.items():
            durations = sorted(r.duration_ms for r in records)
            server = sum(r.status_code >= 500 for r in records)
            stats.append(EndpointStats(
                route_name=route_name, method=method, endpoint=endpoint, requests=len(records),
                client_errors=sum(400 <= r.status_code < 500 for r in records), server_errors=server,
                error_rate=error_rate(server, len(records)), avg_ms=_avg(sum(durations), len(durations)) or 0.0,
                p95_ms=nearest_rank(durations, 95), max_ms=durations[-1],
            ))
        stats.sort(key=lambda s: (-s.requests, s.route_name, s.method, s.endpoint))
        return stats[:limit]

    async def status_codes(self, f: UsageFilter) -> list[StatusCount]:
        counts: dict[int, int] = defaultdict(int)
        for r in self._records(f):
            counts[r.status_code] += 1
        return [StatusCount(status_code=code, count=n) for code, n in sorted(counts.items())]

    async def users(self, f: UsageFilter, limit: int) -> list[UserStats]:
        groups: dict[UUID, list[UsageRecord]] = defaultdict(list)
        for r in self._records(f):
            if r.user_id is not None:
                groups[r.user_id].append(r)
        stats = []
        for user_id, records in groups.items():
            user = await self._users.get(user_id)
            stats.append(UserStats(
                user_id=user_id, username=user.username if user else None, requests=len(records),
                client_errors=sum(400 <= r.status_code < 500 for r in records),
                server_errors=sum(r.status_code >= 500 for r in records),
                rate_limited=sum(r.status_code == 429 for r in records),
                avg_ms=_avg(sum(r.duration_ms for r in records), len(records)) or 0.0,
                last_seen=max(r.occurred_at for r in records),
            ))
        stats.sort(key=lambda s: (-s.requests, str(s.user_id)))
        return stats[:limit]

    async def timeseries(self, f: UsageFilter, bucket_seconds: int) -> list[TimeBucket]:
        groups: dict[int, list[UsageRecord]] = defaultdict(list)
        for r in self._records(f):
            groups[math.floor(r.occurred_at.timestamp() / bucket_seconds)].append(r)
        return [_bucket(b, bucket_seconds, groups.get(b, [])) for b in bucket_starts(f, bucket_seconds)]

    async def errors(self, f: UsageFilter, limit: int) -> list[ErrorGroup]:
        groups: dict[tuple[str | None, int, str], list[UsageRecord]] = defaultdict(list)
        for r in self._records(f):
            if r.status_code >= 500 or r.error_code is not None:
                groups[(r.error_code, r.status_code, r.route_name)].append(r)
        result = [
            ErrorGroup(error_code=code, status_code=status, route_name=route, count=len(records),
                       last_seen=max(r.occurred_at for r in records))
            for (code, status, route), records in groups.items()
        ]
        result.sort(key=lambda e: (-e.count, e.route_name, e.status_code, e.error_code or ""))
        return result[:limit]

    async def history(self, f: UsageFilter, query: HistoryQuery) -> HistoryPage:
        matches = [
            (row_id, r) for row_id, r in reversed(self._rows(f))  # newest first
            if (query.before_id is None or row_id < query.before_id)
            and (query.status_code is None or r.status_code == query.status_code)
            and (query.status_class is None or r.status_code // 100 == query.status_class)
            and (not query.errors_only or r.status_code >= 500 or r.error_code is not None)
            and (query.error_code is None or r.error_code == query.error_code)
            and (query.correlation_id is None or r.correlation_id == query.correlation_id)
            and (query.request_id is None or r.request_id == query.request_id)
        ]
        page = matches[: query.limit + 1]
        items = [_entry(row_id, r) for row_id, r in page[: query.limit]]
        return HistoryPage(items=items, next_before_id=items[-1].id if len(page) > query.limit else None)


def _bucket(bucket: int, bucket_seconds: int, records: list[UsageRecord]) -> TimeBucket:
    return TimeBucket(
        start=bucket_start(bucket, bucket_seconds),
        requests=len(records),
        client_errors=sum(400 <= r.status_code < 500 for r in records),
        server_errors=sum(r.status_code >= 500 for r in records),
        avg_ms=_avg(sum(r.duration_ms for r in records), len(records)),
    )


def _entry(row_id: int, r: UsageRecord) -> UsageEntry:
    return UsageEntry(
        id=row_id, occurred_at=r.occurred_at, route_name=r.route_name, method=r.method, path=r.path,
        endpoint=r.endpoint, status_code=r.status_code, duration_ms=r.duration_ms, error_code=r.error_code,
        user_id=r.user_id, api_key_id=r.api_key_id, client_ip=r.client_ip, request_id=r.request_id,
        correlation_id=r.correlation_id,
    )


# --- SQL ---------------------------------------------------------------------------------


class epoch_bucket(FunctionElement):
    """``floor(seconds since 1970 / size)`` for a timestamp column: the time-bucket number.

    Each database spells "seconds since the epoch" differently, so the SQL is
    chosen per dialect when the query is compiled.
    """

    type = BigInteger()
    inherit_cache = True
    name = "epoch_bucket"


@compiles(epoch_bucket, "postgresql")
def _epoch_bucket_postgresql(element, compiler, **kw) -> str:  # noqa: ANN001
    column, size = list(element.clauses)
    return f"CAST(floor(extract(epoch FROM {compiler.process(column, **kw)}) / {compiler.process(size, **kw)}) AS BIGINT)"


@compiles(epoch_bucket, "sqlite")
def _epoch_bucket_sqlite(element, compiler, **kw) -> str:  # noqa: ANN001
    column, size = list(element.clauses)
    return f"(CAST(strftime('%s', {compiler.process(column, **kw)}) AS INTEGER) / {compiler.process(size, **kw)})"


U = ApiUsageRow


def _conditions(f: UsageFilter) -> list[ColumnElement[bool]]:
    conditions = [U.occurred_at >= f.since, U.occurred_at < f.until]
    if f.route_name is not None:
        conditions.append(U.route_name == f.route_name)
    if f.user_id is not None:
        conditions.append(U.user_id == f.user_id)
    if f.api_key_id is not None:
        conditions.append(U.api_key_id == f.api_key_id)
    return conditions


def _count_if(condition) -> ColumnElement[int]:  # noqa: ANN001
    return func.coalesce(func.sum(case((condition, 1), else_=0)), 0)


def _percentile(ranked, percent: int):  # noqa: ANN001, ANN202
    # The row whose position in duration order is ceil(percent * n / 100).
    # `//` is integer division in SQLAlchemy 2 (`/` would be true division).
    return func.max(case((ranked.c.rn == (percent * ranked.c.n + 99) // 100, ranked.c.duration_ms)))


def _is_error():  # noqa: ANN202
    return or_(U.status_code >= 500, U.error_code.is_not(None))


class SqlAnalytics:
    def __init__(self, sessions: async_sessionmaker[AsyncSession]) -> None:
        self._sessions = sessions

    async def _all(self, statement) -> list:  # noqa: ANN001
        async with self._sessions() as session:
            return list((await session.execute(statement)).all())

    async def summary(self, f: UsageFilter) -> Summary:
        ranked = (
            select(
                U.duration_ms, U.status_code, U.user_id, U.api_key_id,
                func.row_number().over(order_by=U.duration_ms).label("rn"),
                func.count().over().label("n"),
            ).where(*_conditions(f)).subquery()
        )
        row = (await self._all(select(
            func.count(),
            _count_if(ranked.c.status_code < 400),
            _count_if(and_(ranked.c.status_code >= 400, ranked.c.status_code < 500)),
            _count_if(ranked.c.status_code >= 500),
            func.avg(ranked.c.duration_ms),
            _percentile(ranked, 50), _percentile(ranked, 95), _percentile(ranked, 99),
            func.max(ranked.c.duration_ms),
            func.count(func.distinct(ranked.c.user_id)),
            func.count(func.distinct(ranked.c.api_key_id)),
        )))[0]
        requests, ok, client, server, avg, p50, p95, p99, longest, users, keys = row
        return Summary(
            requests=requests, successful=ok, client_errors=client, server_errors=server,
            error_rate=error_rate(server, requests), avg_ms=round(float(avg), 2) if avg is not None else None,
            p50_ms=p50, p95_ms=p95, p99_ms=p99, max_ms=longest, distinct_users=users, distinct_api_keys=keys,
        )

    async def endpoints(self, f: UsageFilter, limit: int) -> list[EndpointStats]:
        endpoint = func.coalesce(U.endpoint, U.path)  # rows from before Brick 9 have no template
        group = (U.route_name, U.method, endpoint)
        ranked = (
            select(
                U.route_name, U.method, endpoint.label("endpoint"), U.status_code, U.duration_ms,
                func.row_number().over(partition_by=group, order_by=U.duration_ms).label("rn"),
                func.count().over(partition_by=group).label("n"),
            ).where(*_conditions(f)).subquery()
        )
        requests = func.count().label("requests")
        rows = await self._all(
            select(
                ranked.c.route_name, ranked.c.method, ranked.c.endpoint, requests,
                _count_if(and_(ranked.c.status_code >= 400, ranked.c.status_code < 500)),
                _count_if(ranked.c.status_code >= 500),
                func.avg(ranked.c.duration_ms), _percentile(ranked, 95), func.max(ranked.c.duration_ms),
            )
            .group_by(ranked.c.route_name, ranked.c.method, ranked.c.endpoint)
            .order_by(requests.desc(), ranked.c.route_name, ranked.c.method, ranked.c.endpoint)
            .limit(limit)
        )
        return [
            EndpointStats(
                route_name=route, method=method, endpoint=ep, requests=n, client_errors=client,
                server_errors=server, error_rate=error_rate(server, n), avg_ms=round(float(avg), 2),
                p95_ms=p95, max_ms=longest,
            )
            for route, method, ep, n, client, server, avg, p95, longest in rows
        ]

    async def status_codes(self, f: UsageFilter) -> list[StatusCount]:
        rows = await self._all(
            select(U.status_code, func.count()).where(*_conditions(f)).group_by(U.status_code).order_by(U.status_code)
        )
        return [StatusCount(status_code=code, count=n) for code, n in rows]

    async def users(self, f: UsageFilter, limit: int) -> list[UserStats]:
        requests = func.count().label("requests")
        rows = await self._all(
            select(
                U.user_id, UserRow.username, requests,
                _count_if(and_(U.status_code >= 400, U.status_code < 500)),
                _count_if(U.status_code >= 500), _count_if(U.status_code == 429),
                func.avg(U.duration_ms), func.max(U.occurred_at),
            )
            .outerjoin(UserRow, UserRow.id == U.user_id)
            .where(*_conditions(f), U.user_id.is_not(None))
            .group_by(U.user_id, UserRow.username)
            .order_by(requests.desc(), U.user_id)
            .limit(limit)
        )
        return [
            UserStats(
                user_id=user_id, username=username, requests=n, client_errors=client, server_errors=server,
                rate_limited=limited, avg_ms=round(float(avg), 2), last_seen=_utc(last_seen),
            )
            for user_id, username, n, client, server, limited, avg, last_seen in rows
        ]

    async def timeseries(self, f: UsageFilter, bucket_seconds: int) -> list[TimeBucket]:
        bucket = epoch_bucket(U.occurred_at, bucket_seconds).label("bucket")
        rows = await self._all(
            select(
                bucket, func.count(),
                _count_if(and_(U.status_code >= 400, U.status_code < 500)),
                _count_if(U.status_code >= 500), func.avg(U.duration_ms),
            ).where(*_conditions(f)).group_by(bucket)
        )
        found = {int(b): (n, client, server, avg) for b, n, client, server, avg in rows}
        series = []
        for b in bucket_starts(f, bucket_seconds):
            n, client, server, avg = found.get(b, (0, 0, 0, None))
            series.append(TimeBucket(
                start=bucket_start(b, bucket_seconds), requests=n, client_errors=client, server_errors=server,
                avg_ms=round(float(avg), 2) if avg is not None else None,
            ))
        return series

    async def errors(self, f: UsageFilter, limit: int) -> list[ErrorGroup]:
        count = func.count().label("count")
        rows = await self._all(
            select(U.error_code, U.status_code, U.route_name, count, func.max(U.occurred_at))
            .where(*_conditions(f), _is_error())
            .group_by(U.error_code, U.status_code, U.route_name)
            .order_by(count.desc(), U.route_name, U.status_code, U.error_code)
            .limit(limit)
        )
        return [
            ErrorGroup(error_code=code, status_code=status, route_name=route, count=n, last_seen=_utc(last))
            for code, status, route, n, last in rows
        ]

    async def history(self, f: UsageFilter, query: HistoryQuery) -> HistoryPage:
        conditions = _conditions(f)
        if query.before_id is not None:
            conditions.append(U.id < query.before_id)
        if query.status_code is not None:
            conditions.append(U.status_code == query.status_code)
        if query.status_class is not None:
            low = query.status_class * 100
            conditions += [U.status_code >= low, U.status_code < low + 100]
        if query.errors_only:
            conditions.append(_is_error())
        if query.error_code is not None:
            conditions.append(U.error_code == query.error_code)
        if query.correlation_id is not None:
            conditions.append(U.correlation_id == query.correlation_id)
        if query.request_id is not None:
            conditions.append(U.request_id == query.request_id)
        # Keyset pagination: "id < cursor ORDER BY id DESC" costs the same on
        # page 1000 as on page 1, unlike OFFSET, and doesn't skip or repeat
        # rows when new ones arrive between pages.
        async with self._sessions() as session:
            result = await session.scalars(
                select(U).where(*conditions).order_by(U.id.desc()).limit(query.limit + 1)
            )
            rows = list(result)
        items = [_row_entry(row) for row in rows[: query.limit]]
        return HistoryPage(items=items, next_before_id=items[-1].id if len(rows) > query.limit else None)


def _utc(value: datetime) -> datetime:
    # Aggregates such as MAX() bypass the column type, so SQLite hands back a
    # naive datetime (or even a string); normalise like UTCDateTime does.
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _row_entry(row: ApiUsageRow) -> UsageEntry:
    return UsageEntry(
        id=row.id, occurred_at=row.occurred_at, route_name=row.route_name, method=row.method, path=row.path,
        endpoint=row.endpoint, status_code=row.status_code, duration_ms=row.duration_ms,
        error_code=row.error_code, user_id=row.user_id, api_key_id=row.api_key_id, client_ip=row.client_ip,
        request_id=row.request_id, correlation_id=row.correlation_id,
    )
