"""Public and self-service auth endpoints under /auth."""

from typing import Annotated

from fastapi import APIRouter, Depends, Request, Response, status

from gateway.audit.log import AuditLog
from gateway.auth.dependencies import CurrentPrincipal, get_auth_service
from gateway.auth.errors import AuthError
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
from gateway.abuse.hooks import ensure_not_blocked
from gateway.rate_limiting.dependencies import RateLimited, get_rate_limits, request_ip

router = APIRouter(prefix="/auth", tags=["auth"])

Auth = Annotated[AuthService, Depends(get_auth_service)]


def get_audit(request: Request) -> AuditLog:
    return request.app.state.audit


Audit = Annotated[AuditLog, Depends(get_audit)]


@router.post("/register", response_model=UserPublic, status_code=status.HTTP_201_CREATED)
async def register(body: RegisterRequest, auth: Auth, request: Request, audit: Audit) -> UserPublic:
    """Create an account with the ``user`` role (if self-registration is enabled)."""
    await ensure_not_blocked(request)
    await get_rate_limits(request).check_registration(request_ip(request))
    user = await auth.register(body.username, body.password.get_secret_value())
    await audit.record(
        request, "auth.register", target_type="user", target_id=str(user.id),
        actor_user_id=user.id, actor_username=user.username,
    )
    return UserPublic.from_record(user)


@router.post("/token", response_model=TokenResponse)
async def issue_token(
    body: Credentials, auth: Auth, response: Response, request: Request, audit: Audit
) -> TokenResponse:
    """Exchange a username and password for a short-lived bearer token."""
    # Checked before the (deliberately slow) password hash, so a brute-force
    # attempt costs the attacker a 429 and the gateway almost nothing.
    await ensure_not_blocked(request)
    await get_rate_limits(request).check_login(request_ip(request), body.username)
    try:
        issued = await auth.login(body.username, body.password.get_secret_value())
    except AuthError as exc:
        # The attempted username is recorded (that's how targeted attacks are
        # spotted). It can't be a mistyped password: usernames are validated
        # to a short lowercase alphabet before this point.
        await audit.record(
            request, "auth.login", outcome="failure", actor_username=body.username,
            details={"reason": type(exc).__name__},
        )
        raise
    await audit.record(request, "auth.login", actor_username=body.username)
    # Tokens are credentials: no proxy or browser may cache this response (RFC 6749 5.1).
    response.headers["Cache-Control"] = "no-store"
    return TokenResponse(access_token=issued.access_token, expires_in=issued.expires_in)


@router.get("/me", response_model=MeResponse, dependencies=[RateLimited])
async def me(principal: CurrentPrincipal, auth: Auth) -> MeResponse:
    user = await auth.get_user(principal.user_id)
    base = UserPublic.from_record(user)
    return MeResponse(
        **base.model_dump(),
        auth_method=principal.auth_method,
        effective_roles=sorted(principal.roles),
        api_key_id=principal.api_key_id,
    )


@router.post("/api-keys", response_model=ApiKeyCreated, status_code=status.HTTP_201_CREATED, dependencies=[RateLimited])
async def create_api_key(
    body: ApiKeyCreate, principal: CurrentPrincipal, auth: Auth, response: Response, request: Request, audit: Audit
) -> ApiKeyCreated:
    """Create a key for the calling user. The full key is returned only in this response."""
    record, plaintext = await auth.create_api_key(
        principal,
        name=body.name,
        roles=frozenset(body.roles) if body.roles else None,
        expires_in_days=body.expires_in_days,
    )
    response.headers["Cache-Control"] = "no-store"
    await audit.record(  # never the key itself
        request, "api_key.create", target_type="api_key", target_id=record.key_id,
        details={"name": record.name, "roles": sorted(record.roles), "expires_at": record.expires_at},
    )
    return ApiKeyCreated(**ApiKeyInfo.from_record(record).model_dump(), api_key=plaintext)


@router.get("/api-keys", response_model=list[ApiKeyInfo], dependencies=[RateLimited])
async def list_api_keys(principal: CurrentPrincipal, auth: Auth) -> list[ApiKeyInfo]:
    return [ApiKeyInfo.from_record(key) for key in await auth.list_api_keys(principal)]


@router.delete("/api-keys/{key_id}", status_code=status.HTTP_204_NO_CONTENT, dependencies=[RateLimited])
async def revoke_api_key(
    key_id: str, principal: CurrentPrincipal, auth: Auth, request: Request, audit: Audit
) -> Response:
    """Revoke one of your keys (admins may revoke anyone's). Idempotent."""
    key = await auth.revoke_api_key(principal, key_id)
    await audit.record(
        request, "api_key.revoke", target_type="api_key", target_id=key_id, details={"owner_id": key.owner_id}
    )
    return Response(status_code=status.HTTP_204_NO_CONTENT)
