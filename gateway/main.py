"""Gateway entry point.

Run with ``python -m gateway.main`` or ``uvicorn gateway.main:app``.
"""

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI

from core.app_factory import create_app
from core.server import run_server
from gateway.config import GatewaySettings, get_settings
from gateway.routes import router
from gateway.routing.admin import router as admin_router
from gateway.routing.proxy import ReverseProxy, create_upstream_client
from gateway.routing.registry import ServiceRegistry
from gateway.routing.route import ProxyRoute

logger = logging.getLogger(__name__)


def build_app(
    settings: GatewaySettings | None = None,
    *,
    upstream_transport: httpx.AsyncBaseTransport | None = None,
) -> FastAPI:
    """Build the gateway.

    ``upstream_transport`` lets tests route upstream traffic to in-process
    apps or mocks instead of the network.
    """
    settings = settings or get_settings()
    registry = ServiceRegistry(settings.services)

    @asynccontextmanager
    async def upstream_client(app: FastAPI) -> AsyncIterator[None]:
        async with create_upstream_client(settings, upstream_transport) as client:
            app.state.proxy = ReverseProxy(client, settings)
            for route in registry.list():
                logger.info("Route %s -> %s (%s)", route.prefix, route.upstream_url, route.name)
            try:
                yield
            finally:
                app.state.proxy = None

    app = create_app(
        settings,
        title="QueuingKong API Gateway",
        description="Central entry point for QueuingKong backend services.",
        routers=[router, admin_router],
        resources=upstream_client,
    )
    app.state.service_registry = registry
    app.state.proxy = None
    # Appended last: the gateway's own endpoints are matched first.
    app.router.routes.append(ProxyRoute(registry))
    return app


app = build_app()

if __name__ == "__main__":
    run_server("gateway.main:app", get_settings())
