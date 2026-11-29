from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status

from services.product_service.repository import InMemoryProductRepository
from services.product_service.schemas import Product, ProductCreate

router = APIRouter(prefix="/products", tags=["products"])


def get_repository(request: Request) -> InMemoryProductRepository:
    return request.app.state.product_repository


Repository = Annotated[InMemoryProductRepository, Depends(get_repository)]


@router.get("", response_model=list[Product])
async def list_products(
    repository: Repository,
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
    in_stock: bool | None = None,
) -> list[Product]:
    return repository.list(limit=limit, offset=offset, in_stock=in_stock)


@router.get("/{product_id}", response_model=Product)
async def get_product(product_id: int, repository: Repository) -> Product:
    product = repository.get(product_id)
    if product is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"Product {product_id} not found")
    return product


@router.post("", response_model=Product, status_code=status.HTTP_201_CREATED)
async def create_product(data: ProductCreate, repository: Repository) -> Product:
    return repository.create(data)
