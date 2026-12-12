"""Analytics endpoints: /admin/analytics/* (admin role) and /auth/me/usage (any caller).

Every endpoint takes a time window: ``since`` (default: 24 hours before
``until``) and ``until`` (default: now). Windows are capped at
``GATEWAY_ANALYTICS_MAX_WINDOW_DAYS``, because each query scans the rows in it.
Timestamps without a timezone are read as UTC.
"""

from datetime import UTC, datetime, timedelta
from typing import Annotated, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from pydantic import BaseModel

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
)
from gateway.analytics.store import AnalyticsStore
from gateway.auth.dependencies import CurrentPrincipal, require_roles
from gateway.auth.models import Role
from gateway.rate_limiting.dependencies import RateLimited

BUCKETS = {"minute": 60, "hour": 3600, "day": 86400}
MAX_BUCKETS = 1500  # points per time series

admin_router = APIRouter(
    prefix="/admin/analytics",
    tags=["admin: analytics"],
    dependencies=[RateLimited, Depends(require_roles(Role.ADMIN))],
)
self_router = APIRouter(prefix="/auth", tags=["auth"], dependencies=[RateLimited])


def get_analytics(request: Request) -> AnalyticsStore:
    return request.app.state.analytics


Analytics = Annotated[AnalyticsStore, Depends(get_analytics)]


def _utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def time_window(request: Request, since: datetime | None, until: datetime | None) -> tuple[datetime, datetime]:
    until = _utc(until) if until else datetime.now(UTC)
    since = _utc(since) if since else until - timedelta(hours=24)
    if since >= until:
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, "'since' must be before 'until'")
    max_days = request.app.state.settings.analytics_max_window_days
    if until - since > timedelta(days=max_days):
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, f"The time window may span at most {max_days} days")
    return since, until


def usage_filter(
    request: Request,
    since: Annotated[datetime | None, Query(description="Start (inclusive), ISO 8601")] = None,
    until: Annotated[datetime | None, Query(description="End (exclusive), ISO 8601; default now")] = None,
    route: Annotated[str | None, Query(max_length=64, description="Only this service route")] = None,
    user_id: UUID | None = None,
    api_key_id: Annotated[str | None, Query(max_length=12)] = None,
) -> UsageFilter:
    since, until = time_window(request, since, until)
    return UsageFilter(since=since, until=until, route_name=route, user_id=user_id, api_key_id=api_key_id)


Filter = Annotated[UsageFilter, Depends(usage_filter)]
Limit = Annotated[int, Query(ge=1, le=500)]


class StatusDistribution(BaseModel):
    by_status: list[StatusCount]
    by_class: dict[str, int]  # "2xx": n


class ErrorReport(BaseModel):
    groups: list[ErrorGroup]
    recent: list[UsageEntry]  # newest failed requests, with IDs to find them in the logs


class UsageReport(BaseModel):
    since: datetime
    until: datetime
    summary: Summary
    status_codes: StatusDistribution
    top_endpoints: list[EndpointStats]


def _distribution(counts: list[StatusCount]) -> StatusDistribution:
    classes: dict[str, int] = {}
    for item in counts:
        key = f"{item.status_code // 100}xx"
        classes[key] = classes.get(key, 0) + item.count
    return StatusDistribution(by_status=counts, by_class=classes)


async def _report(analytics: AnalyticsStore, f: UsageFilter) -> UsageReport:
    return UsageReport(
        since=f.since,
        until=f.until,
        summary=await analytics.summary(f),
        status_codes=_distribution(await analytics.status_codes(f)),
        top_endpoints=await analytics.endpoints(f, 20),
    )


@admin_router.get("/summary", response_model=Summary, summary="Totals, error rate and latency percentiles")
async def summary(analytics: Analytics, f: Filter) -> Summary:
    return await analytics.summary(f)


@admin_router.get("/endpoints", response_model=list[EndpointStats], summary="Per-endpoint statistics")
async def endpoints(analytics: Analytics, f: Filter, limit: Limit = 50) -> list[EndpointStats]:
    return await analytics.endpoints(f, limit)


@admin_router.get("/status-codes", response_model=StatusDistribution, summary="Status code distribution")
async def status_codes(analytics: Analytics, f: Filter) -> StatusDistribution:
    return _distribution(await analytics.status_codes(f))


@admin_router.get("/users", response_model=list[UserStats], summary="Most active users")
async def users(analytics: Analytics, f: Filter, limit: Limit = 50) -> list[UserStats]:
    return await analytics.users(f, limit)


@admin_router.get("/users/{user_id}", response_model=UsageReport, summary="One user's usage")
async def user_usage(user_id: UUID, analytics: Analytics, f: Filter) -> UsageReport:
    return await _report(analytics, UsageFilter(f.since, f.until, f.route_name, user_id, f.api_key_id))


@admin_router.get("/timeseries", response_model=list[TimeBucket], summary="Requests and errors over time")
async def timeseries(
    analytics: Analytics, f: Filter, bucket: Literal["minute", "hour", "day"] = "hour"
) -> list[TimeBucket]:
    seconds = BUCKETS[bucket]
    if (f.until - f.since).total_seconds() / seconds > MAX_BUCKETS:
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_CONTENT, f"Too many '{bucket}' buckets; use a larger bucket or a shorter window"
        )
    return await analytics.timeseries(f, seconds)


@admin_router.get("/errors", response_model=ErrorReport, summary="Errors by cause, plus the latest failures")
async def errors(analytics: Analytics, f: Filter, limit: Limit = 50) -> ErrorReport:
    recent = await analytics.history(f, HistoryQuery(errors_only=True, limit=20))
    return ErrorReport(groups=await analytics.errors(f, limit), recent=recent.items)


@admin_router.get("/requests", response_model=HistoryPage, summary="API usage history (newest first)")
async def requests(
    analytics: Analytics,
    f: Filter,
    status_code: Annotated[int | None, Query(ge=100, le=599)] = None,
    status_class: Annotated[int | None, Query(ge=1, le=5, description="2 for 2xx, 5 for 5xx...")] = None,
    errors_only: bool = False,
    error_code: Annotated[str | None, Query(max_length=40)] = None,
    correlation_id: Annotated[str | None, Query(max_length=128)] = None,
    request_id: Annotated[str | None, Query(max_length=32)] = None,
    before_id: Annotated[int | None, Query(ge=1, description="Cursor: next_before_id of the previous page")] = None,
    limit: Limit = 100,
) -> HistoryPage:
    query = HistoryQuery(
        status_code=status_code, status_class=status_class, errors_only=errors_only, error_code=error_code,
        correlation_id=correlation_id, request_id=request_id, before_id=before_id, limit=limit,
    )
    return await analytics.history(f, query)


@self_router.get("/me/usage", response_model=UsageReport, summary="Your own API usage")
async def my_usage(
    principal: CurrentPrincipal,
    analytics: Analytics,
    request: Request,
    since: datetime | None = None,
    until: datetime | None = None,
) -> UsageReport:
    since, until = time_window(request, since, until)
    return await _report(analytics, UsageFilter(since=since, until=until, user_id=principal.user_id))
