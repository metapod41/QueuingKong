"""In-memory product storage (replaced by PostgreSQL in Brick 7)."""

from datetime import UTC, datetime
from decimal import Decimal
from itertools import count

from services.product_service.schemas import Product, ProductCreate


class InMemoryProductRepository:
    def __init__(self) -> None:
        self._products: dict[int, Product] = {}
        self._ids = count(1)

    def create(self, data: ProductCreate) -> Product:
        product = Product(id=next(self._ids), created_at=datetime.now(UTC), **data.model_dump())
        self._products[product.id] = product
        return product

    def get(self, product_id: int) -> Product | None:
        return self._products.get(product_id)

    def list(self, *, limit: int, offset: int, in_stock: bool | None = None) -> list[Product]:
        products = list(self._products.values())
        if in_stock is not None:
            products = [p for p in products if (p.stock > 0) == in_stock]
        return products[offset : offset + limit]


def seed_demo_products(repository: InMemoryProductRepository) -> None:
    repository.create(ProductCreate(name="Mechanical Keyboard", price=Decimal("89.99"), stock=25))
    repository.create(ProductCreate(name="Wireless Mouse", price=Decimal("29.50"), stock=100))
    repository.create(ProductCreate(name="4K Monitor", price=Decimal("349.00"), stock=0))
