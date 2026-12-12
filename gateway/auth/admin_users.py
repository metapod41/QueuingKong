"""User administration under /admin/users (admin role required)."""

from typing import Annotated

from fastapi import APIRouter, Depends, Request, status

from gateway.auth.dependencies import get_auth_service, require_roles
from gateway.auth.routes import Audit
from gateway.auth.models import Role
from gateway.auth.schemas import AdminUserCreate, AdminUserUpdate, UserPublic
from gateway.auth.service import AuthService
from gateway.rate_limiting.dependencies import RateLimited

router = APIRouter(
    prefix="/admin/users",
    tags=["admin: users"],
    dependencies=[RateLimited, Depends(require_roles(Role.ADMIN))],
)

Auth = Annotated[AuthService, Depends(get_auth_service)]


@router.get("", response_model=list[UserPublic])
async def list_users(auth: Auth) -> list[UserPublic]:
    return [UserPublic.from_record(user) for user in await auth.list_users()]


@router.post("", response_model=UserPublic, status_code=status.HTTP_201_CREATED)
async def create_user(body: AdminUserCreate, auth: Auth, request: Request, audit: Audit) -> UserPublic:
    user = await auth.create_user(body.username, body.password.get_secret_value(), frozenset(body.roles))
    await audit.record(
        request, "user.create", target_type="user", target_id=str(user.id),
        details={"username": user.username, "roles": sorted(user.roles)},
    )
    return UserPublic.from_record(user)


@router.patch("/{username}", response_model=UserPublic)
async def update_user(username: str, body: AdminUserUpdate, auth: Auth, request: Request, audit: Audit) -> UserPublic:
    """Change roles and/or disable an account. Takes effect on the user's next request."""
    user = await auth.update_user(
        username,
        roles=frozenset(body.roles) if body.roles is not None else None,
        disabled=body.disabled,
    )
    await audit.record(
        request, "user.update", target_type="user", target_id=str(user.id),
        details={"username": user.username, **body.model_dump(exclude_none=True)},
    )
    return UserPublic.from_record(user)
