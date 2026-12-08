"""Plugs the service registry into Starlette's router.

Instead of a catch-all ``/{path:path}`` endpoint, the proxy is a custom route
whose ``matches()`` consults the registry. It claims a request only when a
registered prefix owns the path, which keeps the gateway's own routing intact:
``DELETE /health`` still gets 405 (with an ``Allow`` header) and unknown paths
still get the standard 404, instead of everything being swallowed by the proxy.
"""

from urllib.parse import quote, unquote

from fastapi import HTTPException, Request, status
from starlette.routing import BaseRoute, Match, NoMatchFound
from starlette.types import Receive, Scope, Send

from gateway.auth.dependencies import authenticate_headers
from gateway.auth.policy import authorize_route
from gateway.rate_limiting.identity import client_ip
from gateway.rate_limiting.service import rate_limit_headers
from gateway.routing.registry import RouteMatch, ServiceRegistry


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
        if is_unsafe_path(raw_request_path(scope)):
            raise HTTPException(status.HTTP_400_BAD_REQUEST, "Path contains illegal segments")

        state = scope["app"].state
        proxy = getattr(state, "proxy", None)
        if proxy is None:  # lifespan has not run (or has already finished)
            raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, "Gateway is not ready")

        request = Request(scope, receive)
        # Authenticate whenever credentials are present, even on public routes:
        # a bad token is reported as 401 rather than silently treated as anonymous.
        principal = authenticate_headers(state.auth, request.headers)
        # Limit before authorizing, so repeated forbidden attempts also use up
        # quota; after authenticating, so the limit follows the caller's identity.
        limit = await state.rate_limits.check_request(principal, client_ip(request, state.settings.trusted_proxy_hops))
        authorize_route(principal, route_match.route, request.method)

        response = await proxy.forward(request, route_match, principal)
        if limit is not None:
            response.raw_headers += [
                (name.lower().encode("latin-1"), value.encode("latin-1"))
                for name, value in rate_limit_headers(limit).items()
            ]
        await response(scope, receive, send)

    def url_path_for(self, name: str, /, **path_params: object):  # noqa: ANN201
        raise NoMatchFound(name, path_params)
