"""Filters and result shapes for usage analytics."""

from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from pydantic import BaseModel

PERCENTILES = (50, 95, 99)


@dataclass(frozen=True, slots=True)
class UsageFilter:
    """Which usage rows an aggregation covers. ``since`` inclusive, ``until`` exclusive."""

    since: datetime
    until: datetime
    route_name: str | None = None
    user_id: UUID | None = None
    api_key_id: str | None = None


@dataclass(frozen=True, slots=True)
class HistoryQuery:
    status_code: int | None = None
    status_class: int | None = None  # 2 -> 2xx, 5 -> 5xx
    errors_only: bool = False  # status >= 500 or a gateway error code
    error_code: str | None = None
    correlation_id: str | None = None
    request_id: str | None = None
    before_id: int | None = None  # keyset pagination cursor
    limit: int = 100


def nearest_rank(sorted_values: list[int], percent: int) -> int | None:
    """Nearest-rank percentile: the smallest value with at least ``percent``% of values <= it.

    The SQL implementation computes exactly the same thing (row number
    ``ceil(percent * n / 100)``), so both stores agree to the millisecond.
    """
    if not sorted_values:
        return None
    rank = (percent * len(sorted_values) + 99) // 100  # ceil without floats
    return sorted_values[max(rank, 1) - 1]


class Summary(BaseModel):
    requests: int
    successful: int  # status < 400
    client_errors: int  # 4xx
    server_errors: int  # 5xx
    error_rate: float  # server errors / requests
    avg_ms: float | None
    p50_ms: int | None
    p95_ms: int | None
    p99_ms: int | None
    max_ms: int | None
    distinct_users: int
    distinct_api_keys: int


class EndpointStats(BaseModel):
    route_name: str
    method: str
    endpoint: str
    requests: int
    client_errors: int
    server_errors: int
    error_rate: float
    avg_ms: float
    p95_ms: int | None
    max_ms: int


class StatusCount(BaseModel):
    status_code: int
    count: int


class UserStats(BaseModel):
    user_id: UUID
    username: str | None  # None if the account no longer exists
    requests: int
    client_errors: int
    server_errors: int
    rate_limited: int
    avg_ms: float
    last_seen: datetime


class TimeBucket(BaseModel):
    start: datetime
    requests: int
    client_errors: int
    server_errors: int
    avg_ms: float | None


class ErrorGroup(BaseModel):
    error_code: str | None  # None: an upstream 5xx recorded before error codes existed
    status_code: int
    route_name: str
    count: int
    last_seen: datetime


class UsageEntry(BaseModel):
    id: int
    occurred_at: datetime
    route_name: str
    method: str
    path: str
    endpoint: str | None
    status_code: int
    duration_ms: int
    error_code: str | None
    user_id: UUID | None
    api_key_id: str | None
    client_ip: str | None
    request_id: str | None
    correlation_id: str | None


class HistoryPage(BaseModel):
    items: list[UsageEntry]
    next_before_id: int | None  # pass as before_id for the next (older) page; None at the end


def error_rate(server_errors: int, requests: int) -> float:
    return round(server_errors / requests, 4) if requests else 0.0
