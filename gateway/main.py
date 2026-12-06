"""Gateway entry point.

Run with ``python -m gateway.main`` or ``uvicorn gateway.main:app``.
"""

import logging
import secrets
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta

import httpx
from fastapi import FastAPI
from pwdlib.hashers.argon2 import Argon2Hasher

from core.app_factory import create_app
from core.server import run_server
from gateway.auth.admin_users import router as admin_users_router
from gateway.auth.errors import register_auth_exception_handlers
from gateway.auth.passwords import PasswordService
from gateway.auth.repository import InMemoryApiKeyRepository, InMemoryUserRepository
from gateway.auth.routes import router as auth_router
from gateway.auth.service import AuthService
from gateway.auth.tokens import TokenService
from gateway.config import GatewaySettings, get_settings
from gateway.routes import router
from gateway.routing.admin import router as admin_router
from gateway.routing.proxy import ReverseProxy, create_upstream_client
from gateway.routing.registry import ServiceRegistry
from gateway.routing.route import ProxyRoute

logger = logging.getLogger(__name__)


def _jwt_secret(settings: GatewaySettings) -> str:
    if settings.jwt_secret_key is not None:
        return settings.jwt_secret_key.get_secret_value()
    # Only reachable in development/testing (settings validation forbids it
    # elsewhere). Fine for one local process, but tokens die with the process
    # and are not accepted by any other gateway instance.
    logger.warning("GATEWAY_JWT_SECRET_KEY is not set; using a random per-process signing key")
    return secrets.token_urlsafe(48)


def build_auth_service(settings: GatewaySettings, password_hasher: Argon2Hasher | None = None) -> AuthService:
    return AuthService(
        users=InMemoryUserRepository(),
        api_keys=InMemoryApiKeyRepository(),
        passwords=PasswordService(password_hasher),
        tokens=TokenService(
            _jwt_secret(settings),
            algorithm=settings.jwt_algorithm,
            issuer=settings.jwt_issuer,
            audience=settings.jwt_audience,
            ttl=timedelta(minutes=settings.access_token_ttl_minutes),
        ),
        allow_self_registration=settings.allow_self_registration,
    )


def build_app(
    settings: GatewaySettings | None = None,
    *,
    upstream_transport: httpx.AsyncBaseTransport | None = None,
    password_hasher: Argon2Hasher | None = None,
) -> FastAPI:
    """Build the gateway.

    ``upstream_transport`` lets tests route upstream traffic to in-process
    apps or mocks; ``password_hasher`` lets them use cheap Argon2 parameters.
    """
    settings = settings or get_settings()
    registry = ServiceRegistry(settings.services)
    auth = build_auth_service(settings, password_hasher)

    @asynccontextmanager
    async def resources(app: FastAPI) -> AsyncIterator[None]:
        if settings.bootstrap_admin_username and settings.bootstrap_admin_password:
            await auth.ensure_bootstrap_admin(
                settings.bootstrap_admin_username, settings.bootstrap_admin_password.get_secret_value()
            )
        async with create_upstream_client(settings, upstream_transport) as client:
            app.state.proxy = ReverseProxy(client, settings)
            for route in registry.list():
                access = "public" if route.public else "authenticated"
                logger.info("Route %s -> %s (%s, %s)", route.prefix, route.upstream_url, route.name, access)
            try:
                yield
            finally:
                app.state.proxy = None

    app = create_app(
        settings,
        title="QueuingKong API Gateway",
        description="Central entry point for QueuingKong backend services.",
        routers=[router, auth_router, admin_users_router, admin_router],
        resources=resources,
    )
    register_auth_exception_handlers(app)
    app.state.service_registry = registry
    app.state.auth = auth
    app.state.proxy = None
    # Appended last: the gateway's own endpoints are matched first.
    app.router.routes.append(ProxyRoute(registry))
    return app


app = build_app()

if __name__ == "__main__":
    run_server("gateway.main:app", get_settings())
