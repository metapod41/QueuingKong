"""Auth failures as domain exceptions, mapped to HTTP in one place.

The auth service, the dependencies and the proxy route all raise these; the
handlers registered by :func:`register_auth_exception_handlers` turn them into
the standard error envelope. Each error carries two messages:

* ``public_message`` goes to the client and is deliberately vague for
  credential failures ("Invalid or expired credentials"), so an attacker
  cannot tell an unknown key from a revoked one or a wrong password.
* ``reason`` is logged for operators and audit trails, and never sent.
"""

import logging

from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse

from core.errors import error_response

logger = logging.getLogger(__name__)

REALM = 'Bearer realm="queuingkong"'


class AuthError(Exception):
    status_code = status.HTTP_400_BAD_REQUEST

    def __init__(self, public_message: str, reason: str | None = None) -> None:
        super().__init__(public_message)
        self.public_message = public_message
        self.reason = reason or public_message


class AuthenticationError(AuthError):
    """401: credentials were presented but are not valid."""

    status_code = status.HTTP_401_UNAUTHORIZED


class MissingCredentialsError(AuthenticationError):
    """401: no credentials were presented at all."""


class PermissionDeniedError(AuthError):
    """403: the caller is known but not allowed to do this."""

    status_code = status.HTTP_403_FORBIDDEN


class AccountConflictError(AuthError):
    status_code = status.HTTP_409_CONFLICT


class AuthResourceNotFoundError(AuthError):
    status_code = status.HTTP_404_NOT_FOUND


def _www_authenticate(exc: AuthError) -> dict[str, str] | None:
    # RFC 6750 section 3: a 401 must say which scheme to use; error="invalid_token"
    # distinguishes "you sent a bad token" from "you sent nothing".
    if isinstance(exc, MissingCredentialsError):
        return {"WWW-Authenticate": REALM}
    if isinstance(exc, AuthenticationError):
        return {"WWW-Authenticate": f'{REALM}, error="invalid_token"'}
    return None


async def auth_error_handler(request: Request, exc: AuthError) -> JSONResponse:
    if exc.status_code in (status.HTTP_401_UNAUTHORIZED, status.HTTP_403_FORBIDDEN):
        logger.info("Access denied (%d) on %s %s: %s", exc.status_code, request.method, request.url.path, exc.reason)
    # An authenticated caller trying the admin API without the role is worth an
    # audit record (anonymous 401s are scanner noise; they stay in the logs).
    audit = getattr(request.app.state, "audit", None)
    if exc.status_code == status.HTTP_403_FORBIDDEN and request.url.path.startswith("/admin") and audit is not None:
        await audit.record(
            request, "authorization.denied", outcome="denied",
            details={"method": request.method, "path": request.url.path, "reason": exc.reason},
        )
    return error_response(exc.status_code, exc.public_message, headers=_www_authenticate(exc))


def register_auth_exception_handlers(app: FastAPI) -> None:
    app.add_exception_handler(AuthError, auth_error_handler)
