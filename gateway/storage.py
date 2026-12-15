"""Chooses the storage backend and maps database outages to HTTP.

* ``GATEWAY_DATABASE_URL`` set: PostgreSQL for users, API keys, the service
  registry and usage history (persistent, shared by every gateway instance).
* Unset: in-memory implementations of the same interfaces. Allowed only in
  development and testing (settings validation enforces that).
"""

import logging
from dataclasses import dataclass

from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse
from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.ext.asyncio import AsyncEngine

from core.errors import error_response
from database.engine import create_database_engine, create_session_factory, describe_database_url
from gateway.analytics.store import AnalyticsStore, InMemoryAnalytics, SqlAnalytics
from gateway.audit.log import AuditStore, InMemoryAuditStore, SqlAuditStore
from gateway.auth.repository import (
    ApiKeyRepository,
    InMemoryApiKeyRepository,
    InMemoryUserRepository,
    UserRepository,
)
from gateway.auth.sql_repository import SqlApiKeyRepository, SqlUserRepository
from gateway.config import GatewaySettings
from gateway.routing.store import InMemoryRouteStore, RouteStore, SqlRouteStore
from gateway.usage.recorder import InMemoryUsageStore, SqlUsageStore, UsageStore
from job_queue.schedule_store import InMemoryScheduleStore, ScheduleStore, SqlScheduleStore
from job_queue.store import InMemoryJobStore, JobStore, SqlJobStore

logger = logging.getLogger(__name__)


@dataclass
class Storage:
    users: UserRepository
    api_keys: ApiKeyRepository
    routes: RouteStore
    usage: UsageStore
    analytics: AnalyticsStore
    audit: AuditStore
    jobs: JobStore
    schedules: ScheduleStore
    engine: AsyncEngine | None = None
    owns_engine: bool = False

    @property
    def description(self) -> str:
        return describe_database_url(str(self.engine.url)) if self.engine else "in-memory"


def build_storage(settings: GatewaySettings, engine: AsyncEngine | None = None) -> Storage:
    owns_engine = False
    if engine is None and settings.database_url is not None:
        engine = create_database_engine(
            settings.database_url.get_secret_value(),
            pool_size=settings.database_pool_size,
            max_overflow=settings.database_max_overflow,
            pool_timeout=settings.database_pool_timeout_seconds,
            statement_timeout_ms=settings.database_statement_timeout_ms,
        )
        owns_engine = True
    if engine is None:
        logger.warning("GATEWAY_DATABASE_URL is not set; using in-memory storage (lost on restart, not shared)")
        users = InMemoryUserRepository()
        usage = InMemoryUsageStore()
        jobs = InMemoryJobStore()
        return Storage(
            users, InMemoryApiKeyRepository(), InMemoryRouteStore(), usage,
            InMemoryAnalytics(usage, users), InMemoryAuditStore(), jobs,
            InMemoryScheduleStore(jobs),
        )
    sessions = create_session_factory(engine)
    return Storage(
        SqlUserRepository(sessions),
        SqlApiKeyRepository(sessions),
        SqlRouteStore(sessions),
        SqlUsageStore(sessions),
        SqlAnalytics(sessions),
        SqlAuditStore(sessions),
        SqlJobStore(sessions),
        SqlScheduleStore(sessions),
        engine=engine,
        owns_engine=owns_engine,
    )


async def database_unavailable_handler(request: Request, exc: Exception) -> JSONResponse:
    # Connection refused, pool exhausted, statement timeout, failover in progress...
    # The details go to the log; the client gets a retryable 503.
    logger.error("Database error on %s %s: %s", request.method, request.url.path, type(exc).__name__)
    return error_response(
        status.HTTP_503_SERVICE_UNAVAILABLE, "Service temporarily unavailable", headers={"Retry-After": "5"}
    )


# Exceptions meaning "the database can't be reached right now" (answered with 503).
DATABASE_UNAVAILABLE: tuple[type[Exception], ...] = (DBAPIError, PoolTimeoutError, ConnectionError)


def register_database_handlers(app: FastAPI) -> None:
    for exc_type in DATABASE_UNAVAILABLE:
        app.add_exception_handler(exc_type, database_unavailable_handler)
