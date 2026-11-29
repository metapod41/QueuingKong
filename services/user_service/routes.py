from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status

from services.user_service.repository import DuplicateUserError, InMemoryUserRepository
from services.user_service.schemas import User, UserCreate

router = APIRouter(prefix="/users", tags=["users"])


def get_repository(request: Request) -> InMemoryUserRepository:
    return request.app.state.user_repository


Repository = Annotated[InMemoryUserRepository, Depends(get_repository)]


@router.get("", response_model=list[User])
async def list_users(
    repository: Repository,
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> list[User]:
    return repository.list(limit=limit, offset=offset)


@router.get("/{user_id}", response_model=User)
async def get_user(user_id: int, repository: Repository) -> User:
    user = repository.get(user_id)
    if user is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"User {user_id} not found")
    return user


@router.post("", response_model=User, status_code=status.HTTP_201_CREATED)
async def create_user(data: UserCreate, repository: Repository) -> User:
    try:
        return repository.create(data)
    except DuplicateUserError as exc:
        raise HTTPException(status.HTTP_409_CONFLICT, str(exc)) from exc
