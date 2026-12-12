"""Plugs the service registry into Starlette's router.

Instead of a catch-all ``/{path:path}`` endpoint, the proxy is a custom route
whose ``matches()`` consults the registry. It claims a request only when a
registered prefix owns the path, which keeps the gateway's own routing intact:
``DELETE /health`` still gets 405 (with an ``Allow`` header) and unknown paths
still get the standard 404, instead of everything being swallowed by the proxy.
"""

import time
from datetime import UTC, datetime
from urllib.parse import quote, unquote

from fastapi import HTTPException, Request, status
from starlette.routing import BaseRoute, Match, NoMatchFound
from starlette.types import Receive, Scope, Send

from core.request_context import current_correlation_id, current_request_id
from gateway.abuse.detector import ClientBlocked
from gateway.analytics.endpoints import endpoint_template
from gateway.auth.errors import AuthenticationError, MissingCredentialsError, PermissionDeniedError
from gateway.concurrency.cancellation import CLIENT_CLOSED_REQUEST, ClientDisconnected
from gateway.concurrency.limiter import Overloaded
from gateway.rate_limiting.service import RateLimiterUnavailable, RateLimitExceeded
from gateway.routing.registry import RouteMatch, ServiceRegistry
from gateway.storage import DATABASE_UNAVAILABLE
from gateway.usage.recorder import UsageRecord


def status_for(exc: Exception) -> int:
    """The status code the exception handlers will turn ``exc`` into.

    Must mirror the registered handlers exactly, or usage history records a
    different status than the client received (a database outage once showed
    up as 500s here while clients correctly got 503).
    """
    if isinstance(exc, (RateLimitExceeded, ClientBlocked)):
        return 429
    if isinstance(exc, (RateLimiterUnavailable, Overloaded, *DATABASE_UNAVAILABLE)):
        return 503
    code = getattr(exc, "status_code", 500)  # HTTPException, AuthError subclasses
    return code if isinstance(code, int) and 100 <= code <= 599 else 500


def error_code_for(exc: Exception) -> str:
    """A stable, machine-readable name for why a request failed (for analytics)."""
    if isinstance(exc, RateLimitExceeded):
        return "rate_limited"
    if isinstance(exc, ClientBlocked):
        return "client_blocked"
    if isinstance(exc, RateLimiterUnavailable):
        return "rate_limiter_unavailable"
    if isinstance(exc, Overloaded):
        return "gateway_overloaded"
    if isinstance(exc, DATABASE_UNAVAILABLE):
        return "database_unavailable"
    if isinstance(exc, MissingCredentialsError):
        return "missing_credentials"
    if isinstance(exc, AuthenticationError):
        return "invalid_credentials"
    if isinstance(exc, PermissionDeniedError):
        return "forbidden"
    code = status_for(exc)
    return f"http_{code}" if code != 500 else "internal_error"


def raw_request_path(scope: Scope) -> str:
    """The path exactly as the client sent it, still percent-encoded.

    Forwarding the raw form preserves encodings such as ``%2F`` inside an
    identifier, which decoding and re-encoding would turn into a real ``/``.
    """
    raw = scope.get("raw_path")
    if raw is not None:
        return raw.decode("latin-1").split("?", 1)[0]
    return quote(scope["path"])  # servers that omit raw_path


def is_unsafe_path(raw_path: str) -> bool:
    """Reject dot segments, backslashes and NUL bytes, including encoded forms.

    ``/api/users/../../admin`` (or ``%2e%2e``) could otherwise escape the
    upstream base path, because the upstream resolves the dot segments.
    """
    decoded = unquote(raw_path)
    if "\\" in decoded or "\x00" in decoded:
        return True
    return any(segment in {".", ".."} for segment in decoded.split("/"))


class ProxyRoute(BaseRoute):
    def __init__(self, registry: ServiceRegistry) -> None:
        self.registry = registry

    def matches(self, scope: Scope) -> tuple[Match, Scope]:
        if scope["type"] != "http":
            return Match.NONE, {}
        route_match = self.registry.resolve(raw_request_path(scope))
        if route_match is None:
            return Match.NONE, {}
        # Stash the result so handle() does not resolve a second time (the
        # registry could change between the two calls).
        return Match.FULL, {"route_match": route_match}

    async def handle(self, scope: Scope, receive: Receive, send: Send) -> None:
        route_match: RouteMatch = scope["route_match"]
        request = Request(scope, receive)
        request.state.route_name = route_match.route.name  # for the access log
        state = scope["app"].state
        started = time.perf_counter()
        status_code = 500
        try:
            # Rejections are recorded in the usage history too (path probing is
            # exactly what an administrator wants to see).
            if is_unsafe_path(raw_request_path(scope)):
                request.state.error_code = "unsafe_path"
                raise HTTPException(status.HTTP_400_BAD_REQUEST, "Path contains illegal segments")
            proxy = getattr(state, "proxy", None)
            if proxy is None:  # lifespan has not run (or has already finished)
                request.state.error_code = "gateway_not_ready"
                raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, "Gateway is not ready")

            # Authentication, limits, caching and load balancing: see pipeline.py.
            # Admission control: the slot is held until the response has been
            # fully streamed, because that's how long its resources are in use.
            async with state.admission.slot():
                response = await state.pipeline.handle(request, route_match, proxy)
                status_code = response.status_code
                await response(scope, receive, send)
        except ClientDisconnected:
            status_code = CLIENT_CLOSED_REQUEST  # nobody is listening: send nothing
            request.state.error_code = "client_closed_request"
            request.state.status_override = CLIENT_CLOSED_REQUEST  # nothing was sent; tell the access log
        except Exception as exc:
            status_code = status_for(exc)
            if getattr(request.state, "error_code", None) is None:
                request.state.error_code = error_code_for(exc)
            raise
        finally:
            principal = getattr(request.state, "principal", None)
            error_code = getattr(request.state, "error_code", None)
            if error_code is None and status_code >= 500:
                error_code = "upstream_error"  # the service's own 5xx, passed through
                request.state.error_code = error_code
            raw_path = raw_request_path(scope)
            state.usage.record(
                UsageRecord(
                    occurred_at=datetime.now(UTC),
                    route_name=route_match.route.name,
                    method=request.method,
                    path=raw_path[:512],  # never the query string
                    status_code=status_code,
                    duration_ms=round((time.perf_counter() - started) * 1000),
                    user_id=principal.user_id if principal else None,
                    api_key_id=principal.api_key_id if principal else None,
                    client_ip=getattr(request.state, "client_ip", None),
                    endpoint=endpoint_template(raw_path),
                    error_code=error_code,
                    request_id=current_request_id(),
                    correlation_id=current_correlation_id(),
                )
            )

    def url_path_for(self, name: str, /, **path_params: object):  # noqa: ANN201
        raise NoMatchFound(name, path_params)
