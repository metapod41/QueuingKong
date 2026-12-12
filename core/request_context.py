"""Request and correlation IDs, and one structured access-log line per request.

Two identifiers, with different jobs:

* **Request ID**: identifies one request *as handled by one service*. Always
  generated here (never taken from the caller), so it is unique and can't be
  forged or collide. Returned in ``X-Request-ID``.
* **Correlation ID**: identifies one *logical operation* across every service
  it touches (gateway -> user service -> ..., and in later bricks, jobs). Taken
  from the caller's ``X-Correlation-ID`` (or ``X-Request-ID``, which many
  clients and proxies send) when it is well-formed; otherwise the request ID
  is used. The gateway forwards it to upstreams, which adopt it.

Both are kept in ``contextvars``, so every log record written while handling
the request, from any module and any task started by it, carries them without
being passed around.

The middleware is plain ASGI rather than Starlette's ``BaseHTTPMiddleware``:
it doesn't buffer or re-wrap streaming responses, and adds no extra task.
"""

import logging
import re
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar

from starlette.types import ASGIApp, Message, Receive, Scope, Send

REQUEST_ID_HEADER = "x-request-id"
CORRELATION_ID_HEADER = "x-correlation-id"

request_id_var: ContextVar[str | None] = ContextVar("request_id", default=None)
correlation_id_var: ContextVar[str | None] = ContextVar("correlation_id", default=None)

# Caller-supplied IDs end up in logs, headers and the database. Restricting
# them to a short, safe alphabet rules out log injection (newlines, JSON
# breaking quotes), header injection and oversized values.
_VALID_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}")

# Probes hit these every few seconds; at INFO they would drown everything else.
QUIET_PATHS = frozenset({"/health", "/health/ready"})

access_logger = logging.getLogger("access")


def new_request_id() -> str:
    return uuid.uuid4().hex


def is_valid_id(value: str | None) -> bool:
    return value is not None and _VALID_ID.fullmatch(value) is not None


def current_request_id() -> str | None:
    return request_id_var.get()


def current_correlation_id() -> str | None:
    return correlation_id_var.get()


@contextmanager
def bind_request_context(request_id: str | None, correlation_id: str | None) -> Iterator[None]:
    """Make these IDs current for the duration of the block, then restore the previous ones."""
    request_token = request_id_var.set(request_id)
    correlation_token = correlation_id_var.set(correlation_id)
    try:
        yield
    finally:
        request_id_var.reset(request_token)
        correlation_id_var.reset(correlation_token)


def _header(scope: Scope, name: bytes) -> str | None:
    for key, value in scope.get("headers", ()):
        if key.lower() == name:
            try:
                return value.decode("ascii").strip()
            except UnicodeDecodeError:
                return None
    return None


def _client_ip(scope: Scope, state: dict) -> str | None:
    # The gateway stores the real client address (trusted proxy hops applied,
    # IPv6 bucketed); other services see the direct peer.
    if ip := state.get("client_ip"):
        return ip
    client = scope.get("client")
    return client[0] if client else None


class RequestContextMiddleware:
    def __init__(self, app: ASGIApp, *, access_log: bool = True) -> None:
        self.app = app
        self.access_log = access_log

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        request_id = new_request_id()
        candidates = (_header(scope, b"x-correlation-id"), _header(scope, b"x-request-id"))
        correlation_id = next((c for c in candidates if is_valid_id(c)), request_id)
        # Also kept on the request state: the 500 handler runs *outside* this
        # middleware (in Starlette's ServerErrorMiddleware), after the context
        # variables have been restored, and re-binds them from there.
        state: dict = scope.setdefault("state", {})
        state["request_id"] = request_id
        state["correlation_id"] = correlation_id

        id_headers = [
            (REQUEST_ID_HEADER.encode(), request_id.encode()),
            (CORRELATION_ID_HEADER.encode(), correlation_id.encode()),
        ]
        started = time.perf_counter()
        status_code = 500
        sent_bytes = 0

        async def send_with_ids(message: Message) -> None:
            nonlocal status_code, sent_bytes
            if message["type"] == "http.response.start":
                status_code = message["status"]
                # Replace, never duplicate: a proxied response may carry the
                # upstream service's own IDs.
                headers = [
                    (k, v) for k, v in message.get("headers", ())
                    if k.lower() not in (b"x-request-id", b"x-correlation-id")
                ]
                message = {**message, "headers": headers + id_headers}
            elif message["type"] == "http.response.body":
                sent_bytes += len(message.get("body", b""))
            await send(message)

        # Restored on exit, so an app called in-process by another (tests
        # calling services through ASGITransport) can't overwrite the caller's IDs.
        with bind_request_context(request_id, correlation_id):
            try:
                await self.app(scope, receive, send_with_ids)
            except BaseException:
                status_code = 500  # what ServerErrorMiddleware will send
                raise
            finally:
                if self.access_log:
                    status_code = state.get("status_override", status_code)
                    self._log(scope, state, status_code, sent_bytes, time.perf_counter() - started)

    def _log(self, scope: Scope, state: dict, status_code: int, sent_bytes: int, elapsed: float) -> None:
        path = scope.get("path", "")
        level = logging.DEBUG if path in QUIET_PATHS else logging.INFO
        if not access_logger.isEnabledFor(level):
            return
        duration_ms = round(elapsed * 1000, 2)
        principal = state.get("principal")
        user_agent = _header(scope, b"user-agent")
        access_logger.log(
            level,
            "%s %s %d %.1fms",
            scope.get("method", "-"),
            path,
            status_code,
            duration_ms,
            extra={
                "http": {
                    "method": scope.get("method"),
                    "path": path,  # never the query string: it can carry credentials
                    "route": state.get("route_name"),
                    "status_code": status_code,
                    "duration_ms": duration_ms,
                    "response_bytes": sent_bytes,
                    "client_ip": _client_ip(scope, state),
                    "user_agent": user_agent[:256] if user_agent else None,
                    "user_id": str(principal.user_id) if principal is not None else None,
                    "api_key_id": getattr(principal, "api_key_id", None),
                    "error_code": state.get("error_code"),
                }
            },
        )
