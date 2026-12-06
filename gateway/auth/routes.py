"""Public and self-service auth endpoints under /auth."""

from typing import Annotated

from fastapi import APIRouter, Depends, Response, status

from gateway.auth.dependencies import CurrentPrincipal, get_auth_service
from gateway.auth.schemas import (
    ApiKeyCreate,
    ApiKeyCreated,
    ApiKeyInfo,
    Credentials,
    MeResponse,
    RegisterRequest,
    TokenResponse,
    UserPublic,
)
from gateway.auth.service import AuthService

router = APIRouter(prefix="/auth", tags=["auth"])

Auth = Annotated[AuthService, Depends(get_auth_service)]


@router.post("/register", response_model=UserPublic, status_code=status.HTTP_201_CREATED)
async def register(body: RegisterRequest, auth: Auth) -> UserPublic:
    """Create an account with the ``user`` role (if self-registration is enabled)."""
    user = await auth.register(body.username, body.password.get_secret_value())
    return UserPublic.from_record(user)


@router.post("/token", response_model=TokenResponse)
async def issue_token(body: Credentials, auth: Auth, response: Response) -> TokenResponse:
    """Exchange a username and password for a short-lived bearer token."""
    issued = await auth.login(body.username, body.password.get_secret_value())
    # Tokens are credentials: no proxy or browser may cache this response (RFC 6749 5.1).
    response.headers["Cache-Control"] = "no-store"
    return TokenResponse(access_token=issued.access_token, expires_in=issued.expires_in)


@router.get("/me", response_model=MeResponse)
async def me(principal: CurrentPrincipal, auth: Auth) -> MeResponse:
    user = auth.users.get(principal.user_id)
    base = UserPublic.from_record(user)
    return MeResponse(
        **base.model_dump(),
        auth_method=principal.auth_method,
        effective_roles=sorted(principal.roles),
        api_key_id=principal.api_key_id,
    )


@router.post("/api-keys", response_model=ApiKeyCreated, status_code=status.HTTP_201_CREATED)
async def create_api_key(body: ApiKeyCreate, principal: CurrentPrincipal, auth: Auth, response: Response) -> ApiKeyCreated:
    """Create a key for the calling user. The full key is returned only in this response."""
    record, plaintext = auth.create_api_key(
        principal,
        name=body.name,
        roles=frozenset(body.roles) if body.roles else None,
        expires_in_days=body.expires_in_days,
    )
    response.headers["Cache-Control"] = "no-store"
    return ApiKeyCreated(**ApiKeyInfo.from_record(record).model_dump(), api_key=plaintext)


@router.get("/api-keys", response_model=list[ApiKeyInfo])
async def list_api_keys(principal: CurrentPrincipal, auth: Auth) -> list[ApiKeyInfo]:
    return [ApiKeyInfo.from_record(key) for key in auth.list_api_keys(principal)]


@router.delete("/api-keys/{key_id}", status_code=status.HTTP_204_NO_CONTENT)
async def revoke_api_key(key_id: str, principal: CurrentPrincipal, auth: Auth) -> Response:
    """Revoke one of your keys (admins may revoke anyone's). Idempotent."""
    auth.revoke_api_key(principal, key_id)
    return Response(status_code=status.HTTP_204_NO_CONTENT)
