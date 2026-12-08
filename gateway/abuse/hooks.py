"""Connects abuse detection to the rest of the gateway.

Strikes are recorded in the exception handlers, the one place every 401 and
429 passes through, whether it came from a proxied route, a login attempt or
an admin endpoint. The wrapped handlers then answer exactly as before.
"""

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from gateway.abuse.detector import AbuseDetector, ClientBlocked, client_blocked_handler
from gateway.auth.errors import AuthenticationError, AuthError, MissingCredentialsError, auth_error_handler
from gateway.auth.models import Principal
from gateway.rate_limiting.identity import client_ip, identity_key, ip_bucket
from gateway.rate_limiting.service import RateLimitExceeded, rate_limit_exceeded_handler

# Rate-limit scopes that count as strikes against their own subject. The
# per-account login limit is excluded: an attacker failing logins against a
# victim's account would otherwise get the victim blocked.
STRIKE_SCOPES = frozenset({"anonymous", "user", "api_key", "login-ip", "register"})


def _detector(request: Request) -> AbuseDetector:
    return request.app.state.abuse


def _ip_subject(request: Request) -> str:
    return f"ip:{ip_bucket(client_ip(request, request.app.state.settings.trusted_proxy_hops))}"


async def ensure_not_blocked(request: Request, principal: Principal | None = None) -> None:
    """Raise ClientBlocked if the caller's IP (or identity) is blocked."""
    subjects = [_ip_subject(request)]
    if principal is not None:
        subjects.append(identity_key(principal, "")[1])
    await _detector(request).ensure_allowed(*subjects)


async def _auth_error_with_strike(request: Request, exc: AuthError) -> JSONResponse:
    if isinstance(exc, AuthenticationError) and not isinstance(exc, MissingCredentialsError):
        await _detector(request).record_strike(_ip_subject(request), "invalid credentials")
    return await auth_error_handler(request, exc)


async def _rate_limit_with_strike(request: Request, exc: RateLimitExceeded) -> JSONResponse:
    if exc.scope in STRIKE_SCOPES and exc.identifier:
        await _detector(request).record_strike(exc.identifier, f"rate limit ({exc.scope})")
    return await rate_limit_exceeded_handler(request, exc)


def register_abuse_hooks(app: FastAPI) -> None:
    """Register after the auth and rate-limit handlers: these replace them."""
    app.add_exception_handler(AuthError, _auth_error_with_strike)
    app.add_exception_handler(RateLimitExceeded, _rate_limit_with_strike)
    app.add_exception_handler(ClientBlocked, client_blocked_handler)
