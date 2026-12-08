"""The ordered steps every proxied request goes through.

    1. path safety, gateway readiness                     400 / 503
    2. IP blocked for abuse?                              429  (before any real work)
    3. authenticate                                       401
    4. identity blocked? rate limit                       429
    5. authorize                                          403
    6. response cache lookup (GET on cached routes)       200 from cache, X-Cache: HIT
    7. concurrency cap for the service (throttling)       503
    8. pick a healthy instance (load balancing)           503 if none is healthy
    9. forward, stream back                               502 / 503 / 504
   10. on finish: release the instance, record passive health, fill the cache;
       for successful writes, invalidate the route's cache

Cheap rejections come first, so a blocked or unauthenticated request never
costs a cache lookup or an upstream connection. Abuse strikes for 401s and
429s are recorded by the global exception handlers (``gateway.abuse.hooks``),
so gateway endpoints and proxied routes count them the same way, once.
"""

import logging
import time

from fastapi import HTTPException, Request, status
from starlette.responses import Response

from gateway.abuse.detector import AbuseDetector
from gateway.auth.dependencies import authenticate_headers
from gateway.auth.policy import SAFE_METHODS, authorize_route
from gateway.auth.service import AuthService
from gateway.caching.cache import CachedResponse, CacheLookup, ResponseCache, request_cache_mode, response_is_cacheable
from gateway.load_balancing.pool import NoHealthyInstanceError, UpstreamPool
from gateway.rate_limiting.identity import client_ip, identity_key, ip_bucket
from gateway.rate_limiting.service import RateLimitService, rate_limit_headers
from gateway.routing.proxy import Outcome, ReverseProxy, UpstreamStreamingResponse
from gateway.routing.registry import RouteMatch

logger = logging.getLogger(__name__)

def _add_headers(response: Response, headers: dict[str, str]) -> None:
    response.raw_headers += [(k.lower().encode("latin-1"), v.encode("latin-1")) for k, v in headers.items()]


class ProxyPipeline:
    def __init__(
        self,
        *,
        auth: AuthService,
        rate_limits: RateLimitService,
        abuse: AbuseDetector,
        cache: ResponseCache,
        pool: UpstreamPool,
        trusted_proxy_hops: int,
    ) -> None:
        self.auth = auth
        self.rate_limits = rate_limits
        self.abuse = abuse
        self.cache = cache
        self.pool = pool
        self.trusted_proxy_hops = trusted_proxy_hops

    async def handle(self, request: Request, match: RouteMatch, proxy: ReverseProxy) -> Response:
        route = match.route
        ip = client_ip(request, self.trusted_proxy_hops)
        ip_subject = f"ip:{ip_bucket(ip)}"

        # 2-5: who is calling, may they, and are they within budget?
        await self.abuse.ensure_allowed(ip_subject)
        principal = authenticate_headers(self.auth, request.headers)
        if principal is not None:
            await self.abuse.ensure_allowed(identity_key(principal, ip)[1])
        limit = await self.rate_limits.check_request(principal, ip)
        authorize_route(principal, route, request.method)

        # 6: cache
        mode = request_cache_mode(route, request)
        slot: CacheLookup | None = None
        if mode != "off":
            slot = await self.cache.lookup(route, request, principal, read=mode == "normal")
            if slot is not None and slot.hit is not None:
                response = slot.hit.to_response()
                if limit is not None:
                    _add_headers(response, rate_limit_headers(limit))
                return response

        # 7-8: throttle, then choose an instance
        if route.max_concurrent_requests is not None and self.pool.in_flight(route) >= route.max_concurrent_requests:
            raise HTTPException(
                status.HTTP_503_SERVICE_UNAVAILABLE,
                f"Service '{route.name}' is at capacity",
                headers={"Retry-After": "1"},
            )
        try:
            lease = self.pool.acquire(route)
        except NoHealthyInstanceError:
            logger.warning("No healthy instances for '%s'", route.name)
            raise HTTPException(
                status.HTTP_503_SERVICE_UNAVAILABLE,
                f"Service '{route.name}' has no healthy instances",
                headers={"Retry-After": "5"},
            ) from None

        # 9-10: forward; bookkeeping runs when the exchange finishes
        holder: dict[str, UpstreamStreamingResponse] = {}

        async def on_finish(outcome: Outcome, body: bytes | None) -> None:
            lease.release(
                connection_failed=outcome in (Outcome.CONNECT_ERROR, Outcome.TIMEOUT), error=outcome.value
            )
            upstream_response = holder.get("response")
            if (
                outcome is Outcome.OK
                and body is not None
                and slot is not None
                and upstream_response is not None
                and response_is_cacheable(upstream_response.status_code, upstream_response.upstream_headers)
            ):
                cached = CachedResponse(
                    upstream_response.status_code, upstream_response.upstream_headers, body, time.time()
                )
                await self.cache.store(slot, cached, route.cache_ttl_seconds)

        try:
            response = await proxy.forward(
                request,
                match,
                principal,
                instance_url=lease.instance.url,
                on_finish=on_finish,
                capture_limit=self.cache.max_body_bytes if slot is not None else 0,
            )
        except BaseException:
            lease.release()  # e.g. the client vanished while the body was being read
            raise

        if isinstance(response, UpstreamStreamingResponse):
            holder["response"] = response
            if slot is not None:
                _add_headers(response, {"X-Cache": "MISS"})
            if (
                route.cache_ttl_seconds is not None
                and request.method not in SAFE_METHODS
                and response.status_code < 400
            ):
                # A successful write may have changed anything this route serves.
                await self.cache.invalidate(route.name)
        if limit is not None:
            _add_headers(response, rate_limit_headers(limit))
        return response
