"""Builds a configured FastAPI application.

Each application calls :func:`create_app` with its settings and routers and
gets back an app with logging, error handling, health endpoints and lifecycle
logging already wired up. Building apps through a function rather than at
import time also means tests can create a fresh, isolated app per test.
"""

import logging
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager, nullcontext

from fastapi import APIRouter, FastAPI

from core import __version__
from core.config import BaseServiceSettings
from core.errors import register_exception_handlers
from core.health import ReadinessCheck, create_health_router
from core.logging import configure_logging
from core.request_context import RequestContextMiddleware


def create_app(
    settings: BaseServiceSettings,
    *,
    title: str,
    description: str = "",
    routers: Sequence[APIRouter] = (),
    readiness_checks: Mapping[str, ReadinessCheck] | None = None,
    resources: Callable[[FastAPI], AbstractAsyncContextManager[None]] | None = None,
) -> FastAPI:
    """Build an app.

    ``resources`` is an optional async context manager factory entered at
    startup and exited at shutdown. Applications use it to open and close
    long-lived resources such as connection pools.
    """
    configure_logging(settings.service_name, settings.log_level, log_format=settings.effective_log_format)
    logger = logging.getLogger(settings.service_name)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        logger.info(
            "Starting %s v%s (environment=%s)",
            settings.service_name,
            __version__,
            settings.environment,
        )
        async with resources(app) if resources else nullcontext():
            yield
        logger.info("Shutting down %s", settings.service_name)

    # Interactive API docs are useful in development but expose the full API
    # surface, so they are switched off in production.
    docs_enabled = not settings.is_production
    app = FastAPI(
        title=title,
        description=description,
        version=__version__,
        lifespan=lifespan,
        docs_url="/docs" if docs_enabled else None,
        redoc_url="/redoc" if docs_enabled else None,
        openapi_url="/openapi.json" if docs_enabled else None,
    )
    app.state.settings = settings

    # Request/correlation IDs and the access log. Added first, so it wraps every
    # middleware an application adds later and sees their responses too.
    app.add_middleware(RequestContextMiddleware, access_log=settings.access_log_enabled)
    register_exception_handlers(app)
    app.include_router(create_health_router(settings, readiness_checks))
    for router in routers:
        app.include_router(router)

    return app
