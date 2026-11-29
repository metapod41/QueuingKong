"""User Service entry point.

Run with ``python -m services.user_service.main``.
"""

from fastapi import FastAPI

from core.app_factory import create_app
from core.server import run_server
from services.user_service.config import UserServiceSettings, get_settings
from services.user_service.repository import InMemoryUserRepository, seed_demo_users
from services.user_service.routes import router


def build_app(settings: UserServiceSettings | None = None) -> FastAPI:
    settings = settings or get_settings()
    app = create_app(
        settings,
        title="QueuingKong User Service",
        description="Manages user profiles.",
        routers=[router],
    )
    repository = InMemoryUserRepository()
    if settings.seed_demo_data:
        seed_demo_users(repository)
    app.state.user_repository = repository
    return app


app = build_app()

if __name__ == "__main__":
    run_server("services.user_service.main:app", get_settings())
