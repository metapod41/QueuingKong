"""The ordered steps every proxied request goes through.

    1. path safety, gateway readiness                     400 / 503
    2. IP blocked for abuse?                              429  (before any real work)
    3. authenticate                                       401
    4. identity blocked? rate limit                       429
    5. authorize                                          403
    6. response cache lookup (GET on cached routes)       200 from cache, X-Cache: HIT
    7. concurrency cap for the service (throttling)       503
    6b. concurrent misses for the same entry: one leader fetches, followers
        wait for it and read the fresh cache entry (request coalescing)
    8. attempt loop, up to ``retry.attempts`` times, raced against the client
       disconnecting (then everything is cancelled; status 499):
         circuit breaker admits the call?                 no -> fallback
         pick a healthy instance not yet tried            none -> fallback
         forward, under a hard asyncio deadline (the route's total timeout,
         or the gateway default)
         success -> return; safe-to-retry failure -> back off, next attempt
    9. every attempt failed -> fallback: stale cache, static response, or the error
   10. on finish: release the instance, record passive health, fill the cache;
       for successful writes, invalidate the route's cache

Cheap rejections come first, so a blocked or unauthenticated request never
costs a cache lookup or an upstream connection. Abuse strikes for 401s and
429s are recorded by the global exception handlers (``gateway.abuse.hooks``).

Retries never duplicate side effects: see ``gateway/resilience/retry.py``
for which failures are retried for which methods.
"""

import asyncio
import logging
import math
import time

from fastapi import HTTPException, Request, status
from fastapi.responses import JSONResponse
from starlette.responses import Response

from core.errors import error_response
from gateway.abuse.detector import AbuseDetector
from gateway.auth.dependencies import authenticate_headers
from gateway.auth.models import Principal
from gateway.auth.policy import SAFE_METHODS, authorize_route
from gateway.auth.service import AuthService
from gateway.caching.cache import CachedResponse, CacheLookup, ResponseCache, request_cache_mode, response_is_cacheable
from gateway.concurrency.cancellation import race_disconnect
from gateway.concurrency.singleflight import SingleFlight
from gateway.load_balancing.pool import Lease, NoHealthyInstanceError, UpstreamPool
from gateway.rate_limiting.identity import client_ip, identity_key, ip_bucket
from gateway.rate_limiting.service import RateLimitService, rate_limit_headers
from gateway.resilience.circuit_breaker import CircuitOpenError
from gateway.resilience.registry import ResilienceRegistry
from gateway.resilience.retry import backoff_delay, is_retryable
from gateway.routing.models import ServiceRoute
from gateway.routing.proxy import FinishCallback, Outcome, ReverseProxy, UpstreamStreamingResponse
from gateway.routing.registry import RouteMatch

logger = logging.getLogger(__name__)

# Failures that say something about the instance's health (passive checks).
_INSTANCE_FAILURES = frozenset({Outcome.CONNECT_ERROR, Outcome.CONNECT_TIMEOUT, Outcome.TIMEOUT})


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
        resilience: ResilienceRegistry,
        trusted_proxy_hops: int,
        clock=time.monotonic,
        default_deadline: float = 30.0,
        flights: SingleFlight | None = None,
        coalesce_wait: float = 5.0,
    ) -> None:
        self.default_deadline = default_deadline
        self.flights = flights
        self.coalesce_wait = coalesce_wait
        self.auth = auth
        self.rate_limits = rate_limits
        self.abuse = abuse
        self.cache = cache
        self.pool = pool
        self.resilience = resilience
        self.trusted_proxy_hops = trusted_proxy_hops
        self._clock = clock

    async def handle(self, request: Request, match: RouteMatch, proxy: ReverseProxy) -> Response:
        route = match.route
        ip = client_ip(request, self.trusted_proxy_hops)
        ip_subject = f"ip:{ip_bucket(ip)}"

        # 2-5: who is calling, may they, and are they within budget?
        request.state.client_ip = ip_bucket(ip)  # for usage records
        await self.abuse.ensure_allowed(ip_subject)
        principal = await authenticate_headers(self.auth, request.headers)
        request.state.principal = principal
        if principal is not None:
            await self.abuse.ensure_allowed(identity_key(principal, ip)[1])
        limit = await self.rate_limits.check_request(principal, ip)
        authorize_route(principal, route, request.method)

        # 6: cache. A stale entry is kept aside as a possible fallback.
        mode = request_cache_mode(route, request)
        slot: CacheLookup | None = None
        if mode != "off":
            slot = await self.cache.lookup(route, request, principal, read=True)
            if mode == "normal" and slot is not None and slot.hit is not None:
                response = slot.hit.to_response()
                if limit is not None:
                    _add_headers(response, rate_limit_headers(limit))
                return response
        stale = slot.stale if slot is not None and route.cache_stale_if_error_seconds else None

        # 6b: coalesce concurrent misses for the same cache entry.
        flight_key: str | None = None
        if mode == "normal" and slot is not None and self.flights is not None:
            key = f"{route.name}|{slot.version}|{slot.fingerprint}"
            flight = self.flights.join(key)
            if flight is None:
                flight_key = key  # we lead: fetch and fill the cache for everyone
            elif await self.flights.wait(flight, self.coalesce_wait):
                again = await self.cache.lookup(route, request, principal, read=True)
                if again is not None and again.hit is not None:
                    response = again.hit.to_response()
                    if limit is not None:
                        _add_headers(response, rate_limit_headers(limit))
                    return response
                # The leader got nothing cacheable: fetch ourselves (not as a leader).

        def finish_flight() -> None:
            if flight_key is not None:
                self.flights.finish(flight_key)

        try:
            # 7: throttle
            if route.max_concurrent_requests is not None and self.pool.in_flight(route) >= route.max_concurrent_requests:
                request.state.error_code = "service_at_capacity"
                raise HTTPException(
                    status.HTTP_503_SERVICE_UNAVAILABLE,
                    f"Service '{route.name}' is at capacity",
                    headers={"Retry-After": "1"},
                )

            # 8-9. Read the body first: the disconnect watcher takes over the receive channel.
            await request.body()
            response = await race_disconnect(
                self._call_upstream(request, match, principal, proxy, slot, stale, finish_flight),
                request.receive,
            )
        except BaseException:
            finish_flight()
            raise
        if not isinstance(response, UpstreamStreamingResponse):
            finish_flight()  # streamed responses finish the flight after filling the cache

        if isinstance(response, UpstreamStreamingResponse):
            if slot is not None:
                _add_headers(response, {"X-Cache": "MISS"})
            if route.cache_ttl_seconds is not None and request.method not in SAFE_METHODS and response.status_code < 400:
                # A successful write may have changed anything this route serves.
                await self.cache.invalidate(route.name)
        if limit is not None:
            _add_headers(response, rate_limit_headers(limit))
        return response

    # --- Attempts ---------------------------------------------------------------------

    def _on_finish(
        self, lease: Lease, route: ServiceRoute, slot: CacheLookup | None, attempt: dict, delivered
    ) -> FinishCallback:
        """Bookkeeping for one attempt; ``attempt`` collects what happened to it."""

        async def on_finish(outcome: Outcome, body: bytes | None) -> None:
            attempt["outcome"] = outcome
            lease.release(connection_failed=outcome in _INSTANCE_FAILURES, error=outcome.value)
            response = attempt.get("response")
            try:
                if (
                    outcome is Outcome.OK
                    and body is not None
                    and slot is not None
                    and response is not None
                    and response_is_cacheable(response.status_code, response.upstream_headers)
                ):
                    cached = CachedResponse(response.status_code, response.upstream_headers, body, time.time())
                    await self.cache.store(
                        slot, cached, route.cache_ttl_seconds, route.cache_stale_if_error_seconds or 0
                    )
            finally:
                if outcome in (Outcome.OK, Outcome.UPSTREAM_ABORTED, Outcome.CLIENT_ABORTED):
                    delivered()  # this response reached (or was cut off from) the client: coalescing ends

        return on_finish

    async def _call_upstream(
        self,
        request: Request,
        match: RouteMatch,
        principal: Principal | None,
        proxy: ReverseProxy,
        slot: CacheLookup | None,
        stale: CachedResponse | None,
        delivered=lambda: None,
    ) -> Response:
        route = match.route
        breaker = self.resilience.breaker_for(route)
        budget = self.resilience.budget_for(route)
        policy = self.resilience.retry_settings_for(route)
        budget.record_request()

        # Every request has a deadline. Without a route-specific one, the gateway
        # default applies, but never shorter than the route's own attempt timeout.
        time_budget = route.total_timeout_seconds or max(self.default_deadline, route.timeout_seconds or 0)
        deadline = self._clock() + time_budget
        tried: set[str] = set()
        last_error: Response | None = None
        last_cause: str | None = None  # error code of the last failed attempt

        for number in range(1, policy.attempts + 1):
            remaining = deadline - self._clock()
            if remaining <= 0:
                break

            try:
                permit = breaker.acquire() if breaker is not None else None
            except CircuitOpenError as exc:
                return self._fallback(route, request, stale, "circuit_open", exc.retry_after, last_error, last_cause)
            try:
                lease = self.pool.acquire(route, exclude=tried)
            except NoHealthyInstanceError:
                if permit is not None:
                    permit.ignore()
                logger.warning("No healthy instances for '%s'", route.name)
                return self._fallback(route, request, stale, "no_healthy_instances", 5, last_error, last_cause)
            tried.add(lease.instance.url)

            attempt: dict = {}
            try:
                # A hard deadline on the whole header phase. httpx timeouts are per
                # operation, so a slowly dripping upstream could otherwise exceed it.
                async with asyncio.timeout(remaining):
                    response = await proxy.forward(
                        request,
                        match,
                        principal,
                        instance_url=lease.instance.url,
                        on_finish=self._on_finish(lease, route, slot, attempt, delivered),
                        capture_limit=self.cache.max_body_bytes if slot is not None else 0,
                        timeout_cap=remaining,
                    )
            except TimeoutError:
                lease.release(connection_failed=True, error="deadline")
                if permit is not None:
                    permit.failure()
                logger.warning("Upstream '%s' exceeded the request deadline at %s", route.name, lease.instance.url)
                last_error = error_response(
                    status.HTTP_504_GATEWAY_TIMEOUT, f"Service '{route.name}' did not respond in time"
                )
                last_cause = "deadline_exceeded"
                break  # the deadline is spent: no retry can start
            except BaseException:
                lease.release()  # e.g. the client vanished while the body was being read
                if permit is not None:
                    permit.ignore()
                raise

            has_more = number < policy.attempts
            if isinstance(response, UpstreamStreamingResponse):
                attempt["response"] = response
                failed = response.status_code in route.circuit_breaker.failure_status_codes
                if permit is not None:
                    permit.failure() if failed else permit.success()
                if not failed:
                    return response
                if has_more and is_retryable(request.method, None, response.status_code, policy) \
                        and await self._may_retry(number, policy, budget, deadline):
                    logger.info("Retrying %s %s after HTTP %d (attempt %d)", request.method, route.name,
                                response.status_code, number)
                    await response.discard()
                    continue
                if stale is not None:  # stale-if-error also covers 5xx (RFC 5861)
                    await response.discard()
                    return self._fallback(route, request, stale, "upstream_error", 5, None, "upstream_error")
                return response  # the service's own error, passed through

            # A transport failure: the proxy already built an error response.
            outcome = attempt.get("outcome")
            if outcome is Outcome.POOL_EXHAUSTED:  # the gateway's limit, not the service's fault
                if permit is not None:
                    permit.ignore()
                request.state.error_code = "upstream_pool_exhausted"
                return response
            if permit is not None:
                permit.failure()
            last_error = response
            last_cause = f"upstream_{outcome.value}" if outcome is not None else "upstream_failed"
            if has_more and is_retryable(request.method, outcome, None, policy) \
                    and await self._may_retry(number, policy, budget, deadline):
                logger.info("Retrying %s %s after %s (attempt %d)", request.method, route.name, outcome, number)
                continue
            break

        return self._fallback(route, request, stale, "upstream_failed", 5, last_error, last_cause)

    async def _may_retry(self, number: int, policy, budget, deadline: float) -> bool:
        """Check the budget and the deadline, then back off. True if a retry should follow."""
        delay = backoff_delay(number, policy)
        if self._clock() + delay >= deadline:
            return False
        if not budget.try_spend():
            logger.warning("Retry budget exhausted; not retrying")
            return False
        if delay > 0:
            await asyncio.sleep(delay)
        return True

    # --- Fallbacks ---------------------------------------------------------------------

    def _fallback(
        self,
        route: ServiceRoute,
        request: Request,
        stale: CachedResponse | None,
        reason: str,
        retry_after: float,
        last_error: Response | None,
        cause: str | None = None,
    ) -> Response:
        """Best answer when the service can't give one: stale cache, static, or an error.

        Records why on ``request.state.error_code`` (usage history, access log),
        also when a fallback hides the failure from the client.
        """
        if reason in ("circuit_open", "no_healthy_instances"):
            request.state.error_code = reason
        else:
            request.state.error_code = cause or reason
        if stale is not None:
            response = stale.to_response(cache_status="STALE")
            _add_headers(response, {"X-Fallback": "stale-cache"})
            logger.info("Serving stale cache for '%s' (%s)", route.name, reason)
            return response
        if route.fallback is not None and reason != "upstream_error":
            response = JSONResponse(route.fallback.body, status_code=route.fallback.status_code,
                                    headers=route.fallback.headers)
            _add_headers(response, {"X-Fallback": "static"})
            return response
        if last_error is not None:
            return last_error
        wait = str(max(1, math.ceil(retry_after)))
        if reason == "circuit_open":
            return error_response(
                status.HTTP_503_SERVICE_UNAVAILABLE,
                f"Service '{route.name}' is temporarily unavailable",
                headers={"Retry-After": wait},
            )
        if reason == "no_healthy_instances":
            return error_response(
                status.HTTP_503_SERVICE_UNAVAILABLE,
                f"Service '{route.name}' has no healthy instances",
                headers={"Retry-After": wait},
            )
        return error_response(status.HTTP_504_GATEWAY_TIMEOUT, f"Service '{route.name}' did not respond in time")
