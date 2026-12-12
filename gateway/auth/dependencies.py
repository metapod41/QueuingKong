"""Reading credentials from a request, plus FastAPI dependencies built on it.

``authenticate_headers`` is the single code path that turns request headers
into a ``Principal``. FastAPI endpoints reach it through the dependencies
below; the proxy route (which is not a FastAPI endpoint) calls it directly.

Accepted credentials, exactly one per request:

* ``Authorization: Bearer <jwt>``  from ``POST /auth/token``
* ``X-API-Key: qk_<id>_<secret>``  from ``POST /auth/api-keys``
"""

from collections.abc import Awaitable, Callable
from typing import Annotated

from fastapi import Depends, Request, Security
from fastapi.security import APIKeyHeader, HTTPBearer
from starlette.datastructures import Headers

from gateway.auth.errors import AuthenticationError, MissingCredentialsError, PermissionDeniedError
from gateway.auth.models import Principal, Role
from gateway.auth.service import AuthService

# Declared so the OpenAPI docs show an "Authorize" button for both schemes.
# auto_error=False: parsing and error responses are handled by our own code.
bearer_scheme = HTTPBearer(auto_error=False, description="JWT from POST /auth/token")
api_key_scheme = APIKeyHeader(name="X-API-Key", auto_error=False, description="Key from POST /auth/api-keys")


async def authenticate_headers(auth: AuthService, headers: Headers) -> Principal | None:
    """Return the caller's identity, None if no credentials were sent, or raise."""
    authorizations = headers.getlist("authorization")
    api_keys = headers.getlist("x-api-key")

    if len(authorizations) + len(api_keys) > 1:
        # Two credentials could identify two different users; refuse to guess.
        raise AuthenticationError("Send exactly one credential: a bearer token or an API key")
    if api_keys:
        return await auth.authenticate_api_key(api_keys[0].strip())
    if not authorizations:
        return None

    scheme, _, token = authorizations[0].partition(" ")
    if scheme.lower() != "bearer" or not token.strip():
        raise AuthenticationError("Authorization header must be 'Bearer <token>'")
    return await auth.authenticate_token(token.strip())


def get_auth_service(request: Request) -> AuthService:
    return request.app.state.auth


async def get_optional_principal(
    request: Request,
    _bearer: Annotated[object, Security(bearer_scheme)] = None,
    _api_key: Annotated[object, Security(api_key_scheme)] = None,
) -> Principal | None:
    principal = await authenticate_headers(get_auth_service(request), request.headers)
    request.state.principal = principal  # for the access log and the audit log
    return principal


async def get_current_principal(
    principal: Annotated[Principal | None, Depends(get_optional_principal)],
) -> Principal:
    if principal is None:
        raise MissingCredentialsError("Authentication required")
    return principal


def require_roles(*roles: Role) -> Callable[..., Awaitable[Principal]]:
    """Dependency factory: the caller must hold at least one of ``roles``."""
    required = frozenset(roles)

    async def checker(principal: Annotated[Principal, Depends(get_current_principal)]) -> Principal:
        if not principal.has_any_role(required):
            names = ", ".join(sorted(required))
            raise PermissionDeniedError(f"Requires role: {names}", f"'{principal.username}' lacks {names}")
        return principal

    return checker


CurrentPrincipal = Annotated[Principal, Depends(get_current_principal)]
AdminPrincipal = Annotated[Principal, Depends(require_roles(Role.ADMIN))]
