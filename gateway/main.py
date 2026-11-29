"""Gateway entry point.

Run with ``python -m gateway.main`` or ``uvicorn gateway.main:app``.
"""

from fastapi import FastAPI

from core.app_factory import create_app
from core.server import run_server
from gateway.config import GatewaySettings, get_settings
from gateway.routes import router


def build_app(settings: GatewaySettings | None = None) -> FastAPI:
    return create_app(
        settings or get_settings(),
        title="QueuingKong API Gateway",
        description="Central entry point for QueuingKong backend services.",
        routers=[router],
    )


app = build_app()

if __name__ == "__main__":
    run_server("gateway.main:app", get_settings())
