"""Product Service entry point.

Run with ``python -m services.product_service.main``.
"""

from fastapi import FastAPI

from core.app_factory import create_app
from core.server import run_server
from services.product_service.config import ProductServiceSettings, get_settings
from services.product_service.repository import InMemoryProductRepository, seed_demo_products
from services.product_service.routes import router


def build_app(settings: ProductServiceSettings | None = None) -> FastAPI:
    settings = settings or get_settings()
    app = create_app(
        settings,
        title="QueuingKong Product Service",
        description="Manages the product catalogue.",
        routers=[router],
    )
    repository = InMemoryProductRepository()
    if settings.seed_demo_data:
        seed_demo_products(repository)
    app.state.product_repository = repository
    return app


app = build_app()

if __name__ == "__main__":
    run_server("services.product_service.main:app", get_settings())
