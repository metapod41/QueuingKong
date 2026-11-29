"""Notification Service entry point.

Run with ``python -m services.notification_service.main``.
"""

from fastapi import FastAPI

from core.app_factory import create_app
from core.server import run_server
from services.notification_service.config import NotificationServiceSettings, get_settings
from services.notification_service.repository import InMemoryNotificationRepository
from services.notification_service.routes import router


def build_app(settings: NotificationServiceSettings | None = None) -> FastAPI:
    app = create_app(
        settings or get_settings(),
        title="QueuingKong Notification Service",
        description="Accepts and records outgoing notifications.",
        routers=[router],
    )
    app.state.notification_repository = InMemoryNotificationRepository()
    return app


app = build_app()

if __name__ == "__main__":
    run_server("services.notification_service.main:app", get_settings())
