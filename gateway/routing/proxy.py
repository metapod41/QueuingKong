"""Asynchronous HTTP reverse proxy.

Forwards a client request to the upstream chosen by the registry and relays
the upstream response back, adjusting only what a proxy must:

* Hop-by-hop headers (RFC 9110 section 7.6.1) describe a single connection,
  not the message, so they are dropped in both directions. This includes any
  header the ``Connection`` header itself names.
* ``Host`` is set to the upstream's host. The client's original host, scheme,
  address and the matched prefix travel in ``X-Forwarded-*`` headers instead.
* ``Location`` headers pointing at the upstream are rewritten to the gateway's
  address, so redirects never leak internal hostnames.

* Credentials (``Authorization``, ``X-API-Key``) are consumed by the gateway
  and *not* forwarded. The verified identity travels instead in
  ``X-User-Id``, ``X-User-Name``, ``X-User-Roles`` and ``X-Auth-Method``;
  copies of those headers sent by the client are discarded, so they cannot be
  spoofed through the gateway.

The method, the rest of the headers, the raw path, the raw query string and
the body are forwarded unchanged. The response body is streamed back chunk by
chunk rather than buffered, so a large download never has to fit in the
gateway's memory.

Transport failures become gateway errors in the standard error envelope:
502 (cannot connect / broken response), 504 (timed out), 503 (local
connection pool exhausted).

The caller picks the upstream instance (load balancing) and is told exactly
once how the exchange ended, through ``on_finish(outcome, body)``: right away
for transport errors, or when the streamed response has been fully sent or
aborted. ``body`` is the complete response body when ``capture_limit`` was
set and the body fit within it (for caching), else None.
"""

import logging
import ssl
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable
from enum import StrEnum
from functools import cache

import httpx
from fastapi import Request, status
from starlette.responses import Response, StreamingResponse
from starlette.types import Receive, Scope, Send

from core.errors import error_response
from core.request_context import current_correlation_id
from gateway.auth.models import Principal
from gateway.config import GatewaySettings
from gateway.routing.registry import RouteMatch

logger = logging.getLogger(__name__)

HOP_BY_HOP_HEADERS = frozenset(
    {
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "proxy-connection",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    }
)

# Identity headers the gateway vouches for. Upstreams may trust them only
# because nothing but the gateway can reach the upstreams (network isolation
# arrives with Docker in Brick 16).
IDENTITY_HEADERS = frozenset({"x-user-id", "x-user-name", "x-user-roles", "x-auth-method"})

# Recomputed, replaced or consumed by the proxy rather than copied from the client.
_REQUEST_HEADERS_SET_BY_PROXY = (
    frozenset({"host", "content-length", "x-forwarded-host", "x-forwarded-proto", "x-forwarded-prefix"})
    | frozenset({"authorization", "x-api-key"})
    # Replaced by the gateway's own (validated) correlation ID; each service
    # generates its own request ID.
    | frozenset({"x-request-id", "x-correlation-id"})
    | IDENTITY_HEADERS
)


class Outcome(StrEnum):
    OK = "ok"
    CONNECT_ERROR = "connect_error"  # no connection: the request never reached the instance
    CONNECT_TIMEOUT = "connect_timeout"  # likewise never sent
    TIMEOUT = "timeout"  # read/write timeout: the instance may have processed the request
    POOL_EXHAUSTED = "pool_exhausted"  # the gateway's own limit, not the instance's fault
    PROTOCOL_ERROR = "protocol_error"  # broken response: may have been processed
    UPSTREAM_ABORTED = "upstream_aborted"  # the upstream failed mid-stream
    CLIENT_ABORTED = "client_aborted"  # the client went away mid-stream (not the upstream's fault)
    DISCARDED = "discarded"  # the gateway dropped the response unsent (to retry elsewhere)


FinishCallback = Callable[[Outcome, bytes | None], Awaitable[None]]


async def _ignore_finish(outcome: Outcome, body: bytes | None) -> None:
    return None


def _connection_tokens(headers: Iterable[tuple[str, str]]) -> set[str]:
    """Header names listed in ``Connection`` are hop-by-hop for this message too."""
    tokens: set[str] = set()
    for name, value in headers:
        if name.lower() == "connection":
            tokens.update(token.strip().lower() for token in value.split(",") if token.strip())
    return tokens


def _end_to_end(headers: list[tuple[str, str]], also_drop: frozenset[str] = frozenset()) -> list[tuple[str, str]]:
    drop = HOP_BY_HOP_HEADERS | _connection_tokens(headers) | also_drop
    return [(name, value) for name, value in headers if name.lower() not in drop]


def build_upstream_headers(
    request: Request, match: RouteMatch, principal: Principal | None = None
) -> list[tuple[str, str]]:
    incoming = [(k.decode("latin-1"), v.decode("latin-1")) for k, v in request.headers.raw]
    headers = _end_to_end(incoming, also_drop=_REQUEST_HEADERS_SET_BY_PROXY)

    # X-Forwarded-For is a chain: each proxy appends the address it saw. Values
    # set by the client are untrusted; only the entries added by proxies you
    # control are reliable (relevant for IP rate limiting in Brick 4).
    if request.client is not None:
        prior = ", ".join(request.headers.getlist("x-forwarded-for"))
        chain = f"{prior}, {request.client.host}" if prior else request.client.host
        headers = [(k, v) for k, v in headers if k.lower() != "x-forwarded-for"]
        headers.append(("x-forwarded-for", chain))

    if host := request.headers.get("host"):
        headers.append(("x-forwarded-host", host))
    headers.append(("x-forwarded-proto", request.url.scheme))
    headers.append(("x-forwarded-prefix", match.route.prefix))
    if correlation_id := current_correlation_id():
        headers.append(("x-correlation-id", correlation_id))

    if principal is not None:
        headers += [
            ("x-user-id", str(principal.user_id)),
            ("x-user-name", principal.username),
            ("x-user-roles", ",".join(sorted(principal.roles))),
            ("x-auth-method", principal.auth_method),
        ]
    return headers


def rewrite_location(location: str, upstream_url: str, prefix: str, gateway_base_url: str) -> str:
    """Map a redirect target inside the instance's path space onto the gateway.

    Handles absolute URLs (``http://127.0.0.1:8001/users/7``) and absolute
    paths (``/users/7``). Targets outside the instance's upstream path are left
    alone because the gateway has no public address for them.
    """
    upstream_path = httpx.URL(upstream_url).raw_path.decode("ascii").rstrip("/")
    public_base = gateway_base_url.rstrip("/") + prefix

    def within(target: str, base: str) -> str | None:
        if target == base:
            return ""
        if target.startswith(base) and target[len(base)] in "/?#":
            return target[len(base) :]
        return None

    if (rest := within(location, upstream_url)) is not None:
        return public_base + rest
    if location.startswith("/") and not location.startswith("//"):
        if upstream_path == "":
            return public_base + location
        if (rest := within(location, upstream_path)) is not None:
            return public_base + rest
    return location


class UpstreamStreamingResponse(StreamingResponse):
    """Streams an upstream body and always releases the upstream connection.

    ``StreamingResponse`` skips its background task when the client
    disconnects mid-stream, so closing the upstream response there would leak
    pooled connections. Closing in ``finally`` covers success, client
    disconnect and errors alike, and is also where ``on_finish`` runs.
    """

    def __init__(
        self,
        upstream: httpx.Response,
        headers: list[tuple[str, str]],
        route_name: str,
        on_finish: FinishCallback = _ignore_finish,
        capture_limit: int = 0,
    ) -> None:
        super().__init__(self._relay(upstream, route_name), status_code=upstream.status_code)
        self.raw_headers = [(k.lower().encode("latin-1"), v.encode("latin-1")) for k, v in headers]
        self.upstream_headers = headers  # before the gateway adds its own (rate limit, cache)
        self._upstream = upstream
        self._on_finish = on_finish
        self._capture_limit = capture_limit
        self._captured: list[bytes] | None = [] if capture_limit > 0 else None
        self._captured_size = 0
        self._completed = False
        self._upstream_failed = False
        self._finished = False

    async def _relay(self, upstream: httpx.Response, route_name: str) -> AsyncIterator[bytes]:
        try:
            # aiter_raw: bytes exactly as received (still gzip-encoded if the
            # upstream compressed them), matching the relayed Content-Encoding
            # and Content-Length headers.
            async for chunk in upstream.aiter_raw():
                if self._captured is not None:
                    self._captured_size += len(chunk)
                    if self._captured_size <= self._capture_limit:
                        self._captured.append(chunk)
                    else:
                        self._captured = None  # too large to cache: stop collecting
                yield chunk
            self._completed = True
        except httpx.TransportError:
            # Status and headers are already sent, so the only honest signal
            # left is to abort the connection; the client sees a truncated body.
            self._upstream_failed = True
            logger.warning("Upstream '%s' failed mid-response; aborting", route_name)
            raise

    async def _finish(self, outcome: Outcome, body: bytes | None) -> None:
        if self._finished:
            return
        self._finished = True
        await self._upstream.aclose()
        try:
            await self._on_finish(outcome, body)
        except Exception:  # bookkeeping must never break the response path
            logger.exception("on_finish callback failed")

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        try:
            await super().__call__(scope, receive, send)
        finally:
            if self._completed:
                outcome = Outcome.OK
            else:
                outcome = Outcome.UPSTREAM_ABORTED if self._upstream_failed else Outcome.CLIENT_ABORTED
            body = b"".join(self._captured) if self._completed and self._captured is not None else None
            await self._finish(outcome, body)

    async def discard(self) -> None:
        """Release the upstream without sending anything (e.g. a 503 about to be retried)."""
        await self._finish(Outcome.DISCARDED, None)


class ReverseProxy:
    def __init__(self, clients: "httpx.AsyncClient | UpstreamClients", settings: GatewaySettings) -> None:
        self._clients = clients if isinstance(clients, UpstreamClients) else UpstreamClients([clients])
        self._default_timeout = settings.upstream_timeout_seconds
        self._connect_timeout = settings.upstream_connect_timeout_seconds

    @property
    def clients(self) -> "UpstreamClients":
        return self._clients

    def _timeout_for(self, match: RouteMatch, cap: float | None = None) -> httpx.Timeout:
        total = match.route.timeout_seconds or self._default_timeout
        if cap is not None:
            total = max(0.001, min(total, cap))  # never past the request's overall deadline
        connect = min(self._connect_timeout, total)
        # read/write apply per network operation (e.g. per chunk), not to the
        # whole exchange. A hard end-to-end deadline arrives with Brick 8.
        return httpx.Timeout(total, connect=connect, pool=connect)

    async def forward(
        self,
        request: Request,
        match: RouteMatch,
        principal: Principal | None = None,
        *,
        instance_url: str | None = None,
        on_finish: FinishCallback = _ignore_finish,
        capture_limit: int = 0,
        timeout_cap: float | None = None,
    ) -> Response:
        route = match.route
        instance_url = instance_url or route.instances[0].url
        query = request.scope.get("query_string", b"")
        url = match.url_for(instance_url) + (f"?{query.decode('latin-1')}" if query else "")

        # The request body is buffered (not streamed) so it has a known length
        # and can be re-sent by the retry policies of Brick 6. Request-size
        # limits that bound this buffer arrive in Brick 19.
        body = await request.body()

        client = self._clients.pick()
        upstream_request = client.build_request(
            request.method,
            url,
            headers=build_upstream_headers(request, match, principal),
            content=body,
            timeout=self._timeout_for(match, timeout_cap),
        )

        try:
            upstream = await client.send(upstream_request, stream=True)
        except httpx.PoolTimeout:
            logger.warning("Connection pool exhausted for '%s' (%s %s)", route.name, request.method, route.prefix)
            await on_finish(Outcome.POOL_EXHAUSTED, None)
            return error_response(
                status.HTTP_503_SERVICE_UNAVAILABLE, f"Gateway is at capacity for service '{route.name}'"
            )
        except httpx.ConnectTimeout:
            logger.warning("Upstream '%s' did not accept a connection in time at %s", route.name, instance_url)
            await on_finish(Outcome.CONNECT_TIMEOUT, None)
            return error_response(status.HTTP_504_GATEWAY_TIMEOUT, f"Service '{route.name}' did not respond in time")
        except httpx.TimeoutException as exc:
            logger.warning("Upstream '%s' timed out at %s (%s)", route.name, instance_url, type(exc).__name__)
            await on_finish(Outcome.TIMEOUT, None)
            return error_response(status.HTTP_504_GATEWAY_TIMEOUT, f"Service '{route.name}' did not respond in time")
        except httpx.ConnectError:
            logger.warning("Upstream '%s' is unreachable at %s", route.name, instance_url)
            await on_finish(Outcome.CONNECT_ERROR, None)
            return error_response(status.HTTP_502_BAD_GATEWAY, f"Service '{route.name}' is unavailable")
        except httpx.TransportError as exc:
            logger.warning("Upstream '%s' transport error (%s)", route.name, type(exc).__name__)
            await on_finish(Outcome.PROTOCOL_ERROR, None)
            return error_response(status.HTTP_502_BAD_GATEWAY, f"Service '{route.name}' returned an invalid response")

        response_headers = _end_to_end(list(upstream.headers.multi_items()))
        gateway_base = str(request.base_url)
        response_headers = [
            (k, rewrite_location(v, instance_url, route.prefix, gateway_base) if k.lower() == "location" else v)
            for k, v in response_headers
        ]
        return UpstreamStreamingResponse(upstream, response_headers, route.name, on_finish, capture_limit)


@cache
def shared_ssl_context() -> ssl.SSLContext:
    """One TLS context per process.

    Building one loads and parses the whole CA bundle, which takes around
    0.4 s. Contexts are safe to share between clients, so every client in the
    process reuses this one.
    """
    return httpx.create_ssl_context()


class UpstreamClients:
    """A few independent HTTP clients, picked round-robin per request.

    Measured in Brick 8: one ``httpx.AsyncClient`` shared by many concurrent
    requests contends on its connection pool. Against an instant upstream it
    went from 248 req/s at concurrency 1 to 62 req/s at concurrency 50; eight
    clients sharing the same load reached 232 req/s. Each shard has its own
    pool (and 1/N of the connection limits), so contention drops while every
    connection is still pooled and reused.
    """

    def __init__(self, clients: list[httpx.AsyncClient]) -> None:
        if not clients:
            raise ValueError("at least one client is required")
        self._clients = clients
        self._next = 0

    def pick(self) -> httpx.AsyncClient:
        client = self._clients[self._next % len(self._clients)]
        self._next += 1
        return client

    @property
    def primary(self) -> httpx.AsyncClient:
        return self._clients[0]

    def __len__(self) -> int:
        return len(self._clients)

    async def __aenter__(self) -> "UpstreamClients":
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        for client in self._clients:
            await client.aclose()


def create_upstream_clients(
    settings: GatewaySettings, transport: httpx.AsyncBaseTransport | None = None
) -> UpstreamClients:
    shards = settings.upstream_client_shards if transport is None else 1  # test transports: one is enough
    max_connections = -(-settings.upstream_max_connections // shards)  # ceiling division
    max_keepalive = -(-settings.upstream_max_keepalive_connections // shards)
    return UpstreamClients(
        [_client(settings, transport, max_connections, max_keepalive) for _ in range(shards)]
    )


def create_upstream_client(
    settings: GatewaySettings, transport: httpx.AsyncBaseTransport | None = None
) -> httpx.AsyncClient:
    """A single client with the full connection limits."""
    return _client(
        settings, transport, settings.upstream_max_connections, settings.upstream_max_keepalive_connections
    )


def _client(
    settings: GatewaySettings, transport: httpx.AsyncBaseTransport | None, max_connections: int, max_keepalive: int
) -> httpx.AsyncClient:
    """Clients are long-lived and pooled: creating one per request would pay a TCP
    (and TLS) handshake on every call and could exhaust ephemeral ports under load.
    """
    return httpx.AsyncClient(
        transport=transport,
        limits=httpx.Limits(
            max_connections=max_connections,
            max_keepalive_connections=max_keepalive,
            keepalive_expiry=settings.upstream_keepalive_expiry_seconds,
        ),
        timeout=settings.upstream_timeout_seconds,
        verify=shared_ssl_context(),
        follow_redirects=False,  # redirects are the client's business; relay them
        trust_env=False,  # ignore HTTP(S)_PROXY env vars: upstreams are internal
    )
