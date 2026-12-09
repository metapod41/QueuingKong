"""Response caching in Redis.

What is cached
--------------
Only ``GET`` requests on routes with ``cache_ttl_seconds``, and only ``200``
responses that are safe to share: no ``Set-Cookie``, no
``Cache-Control: no-store / private / no-cache``, no ``Vary`` on headers the
key doesn't include, and a body no larger than ``max_body_bytes``. A client
sending ``Cache-Control: no-cache`` skips the lookup (and gets a fresh copy
that refreshes the cache); ``no-store`` skips caching entirely.

Who shares an entry
-------------------
The key always includes the method, raw path, raw query, ``Accept`` and
``Accept-Encoding`` (the body is relayed exactly as encoded). With
``cache_scope="user"`` (the default) it also includes the caller's identity
and roles, so one user can never be served another user's response. Only
routes whose responses are identical for everyone should use ``"shared"``.

Invalidation
------------
* TTL: every entry expires on its own.
* Writes: a successful POST/PUT/PATCH/DELETE through a cached route
  invalidates that whole route.
* Admin: ``DELETE /admin/cache/{route}``, and replacing or removing a route.

Invalidating doesn't delete anything. Every key embeds a per-route version
number, and invalidation is one ``INCR`` of that version: O(1), however many
entries exist. Old entries become unreachable at once and expire by TTL.

The fill race: a response fetched *before* an invalidation must not be stored
as fresh *after* it. Each fill is stored under the version read when its
lookup happened, so a stale fill lands in an already-abandoned version.

Keys use a hash tag (``{route}``) so a route's version and entries share one
Redis Cluster slot.

Stale-if-error (RFC 5861): with ``cache_stale_if_error_seconds``, entries stay
in Redis that much longer than their TTL. Past the TTL they are never served
normally, only as a fallback when the service can't answer (circuit open,
no healthy instance, or all attempts failed).
"""

import base64
import hashlib
import json
import logging
import time
from dataclasses import dataclass

from redis.asyncio import Redis
from redis.exceptions import RedisError
from starlette.requests import Request
from starlette.responses import Response

from gateway.auth.models import Principal
from gateway.resilience.redis_guard import UNGUARDED, RedisGuard
from gateway.routing.models import ServiceRoute

logger = logging.getLogger(__name__)

VARY_HEADERS = ("accept", "accept-encoding")  # included in every key
# Recomputed per response, or describe this particular exchange: never stored.
_NOT_STORED = frozenset({"content-length", "date", "x-ratelimit-limit", "x-ratelimit-remaining",
                         "x-ratelimit-reset", "retry-after", "x-cache", "age"})


def _cache_control(value: str | None) -> set[str]:
    return {part.strip().split("=")[0].lower() for part in (value or "").split(",") if part.strip()}


def request_cache_mode(route: ServiceRoute, request: Request) -> str:
    """``"off"`` (don't touch the cache), ``"refresh"`` (skip lookup, store) or ``"normal"``."""
    if route.cache_ttl_seconds is None or request.method != "GET":
        return "off"
    directives = _cache_control(request.headers.get("cache-control"))
    if "no-store" in directives:
        return "off"
    if "no-cache" in directives or request.headers.get("pragma", "").lower() == "no-cache":
        return "refresh"
    return "normal"


def response_is_cacheable(status_code: int, headers: list[tuple[str, str]]) -> bool:
    if status_code != 200:
        return False
    names = {name.lower(): value for name, value in headers}
    if "set-cookie" in names:
        return False
    if _cache_control(names.get("cache-control")) & {"no-store", "private", "no-cache"}:
        return False
    vary = {part.strip().lower() for part in names.get("vary", "").split(",") if part.strip()}
    return vary <= set(VARY_HEADERS)  # "Vary: *" or other headers: our key can't honour it


@dataclass(frozen=True, slots=True)
class CachedResponse:
    status: int
    headers: list[tuple[str, str]]
    body: bytes
    stored_at: float

    def dumps(self) -> str:
        return json.dumps(
            {"s": self.status, "h": self.headers, "b": base64.b64encode(self.body).decode(), "t": self.stored_at}
        )

    @classmethod
    def loads(cls, raw: bytes | str) -> "CachedResponse":
        data = json.loads(raw)
        return cls(data["s"], [tuple(pair) for pair in data["h"]], base64.b64decode(data["b"]), data["t"])

    def age(self) -> float:
        return max(0.0, time.time() - self.stored_at)

    def to_response(self, cache_status: str = "HIT") -> Response:
        response = Response(content=self.body, status_code=self.status)
        age = max(0, int(time.time() - self.stored_at))
        response.raw_headers = [
            (name.lower().encode("latin-1"), value.encode("latin-1"))
            for name, value in self.headers
            if name.lower() not in _NOT_STORED
        ] + [
            (b"content-length", str(len(self.body)).encode()),
            (b"age", str(age).encode()),
            (b"x-cache", cache_status.encode()),
        ]
        return response


@dataclass(frozen=True, slots=True)
class CacheLookup:
    """Where a response would be stored (version and fingerprint) and what is there now."""

    route_name: str
    version: int
    fingerprint: str
    hit: CachedResponse | None  # fresh: may be served
    stale: CachedResponse | None = None  # past its TTL: only as a fallback


class ResponseCache:
    def __init__(
        self, redis: Redis, *, prefix: str, max_body_bytes: int, enabled: bool = True, guard: RedisGuard = UNGUARDED
    ) -> None:
        self._redis = redis
        self._guard = guard
        self._prefix = prefix
        self.max_body_bytes = max_body_bytes
        self.enabled = enabled
        self._last_failure_log = 0.0

    def _version_key(self, route_name: str) -> str:
        return f"{self._prefix}:{{{route_name}}}:version"

    def _entry_key(self, route_name: str, version: int, fingerprint: str) -> str:
        return f"{self._prefix}:{{{route_name}}}:v{version}:{fingerprint}"

    @staticmethod
    def fingerprint(route: ServiceRoute, request: Request, principal: Principal | None) -> str:
        parts = [request.method, request.scope.get("raw_path", b"").decode("latin-1").split("?", 1)[0],
                 request.scope.get("query_string", b"").decode("latin-1")]
        parts += [request.headers.get(name, "") for name in VARY_HEADERS]
        if route.cache_scope == "user":
            parts.append(f"{principal.user_id}|{','.join(sorted(principal.roles))}" if principal else "anonymous")
        return hashlib.sha256("\n".join(parts).encode()).hexdigest()

    def _warn(self, action: str, exc: Exception) -> None:
        now = time.monotonic()
        if now - self._last_failure_log >= 30:
            self._last_failure_log = now
            logger.warning("Response cache unavailable during %s (%s); bypassing cache", action, type(exc).__name__)

    async def lookup(self, route: ServiceRoute, request: Request, principal: Principal | None, *, read: bool) -> CacheLookup | None:
        """Return the slot this request maps to (and the cached response, if ``read`` and present).

        None means "don't cache" (disabled, or Redis unavailable: fail open).
        """
        if not self.enabled:
            return None
        fingerprint = self.fingerprint(route, request, principal)
        async def fetch() -> tuple[int, bytes | None]:
            current = int(await self._redis.get(self._version_key(route.name)) or 0)
            value = await self._redis.get(self._entry_key(route.name, current, fingerprint)) if read else None
            return current, value

        try:
            version, raw = await self._guard.call(fetch)
        except (RedisError, OSError) as exc:
            self._warn("lookup", exc)
            return None
        entry = None
        if raw is not None:
            try:
                entry = CachedResponse.loads(raw)
            except (ValueError, KeyError, TypeError):
                logger.warning("Discarding unreadable cache entry for '%s'", route.name)
        if entry is not None and entry.age() >= (route.cache_ttl_seconds or 0):
            return CacheLookup(route.name, version, fingerprint, hit=None, stale=entry)
        return CacheLookup(route.name, version, fingerprint, hit=entry, stale=entry)

    async def store(
        self, slot: CacheLookup, response: CachedResponse, ttl_seconds: int, stale_seconds: int = 0
    ) -> None:
        if len(response.body) > self.max_body_bytes:
            return
        try:
            key = self._entry_key(slot.route_name, slot.version, slot.fingerprint)
            # Freshness itself is judged from stored_at; the TTL bounds the stale window.
            await self._guard.call(lambda: self._redis.set(key, response.dumps(), ex=ttl_seconds + stale_seconds))
        except (RedisError, OSError) as exc:
            self._warn("store", exc)

    async def invalidate(self, route_name: str) -> int | None:
        """Make every cached response of ``route_name`` unreachable. Returns the new version."""
        try:
            return int(await self._guard.call(lambda: self._redis.incr(self._version_key(route_name))))
        except (RedisError, OSError) as exc:
            self._warn("invalidation", exc)
            return None
