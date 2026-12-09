"""Applies rate-limit policies, turns decisions into HTTP, and degrades safely.

Policies
--------
| Tier / action     | Key                                  | Default      |
|-------------------|--------------------------------------|--------------|
| Anonymous request | ``anonymous:ip:<ip or /64>``         | 60/minute    |
| User (JWT)        | ``user:user:<user id>``              | 600/minute   |
| API key           | ``api_key:key:<key id>``             | 1200/minute  |
| Login, per IP     | ``login-ip:ip:<ip>``                 | 20/minute    |
| Login, per account| ``login-account:<sha256(username)>`` | 5/minute     |
| Registration      | ``register:ip:<ip>``                 | 10/hour      |

The two login limits together blunt both brute force (many passwords against
one account, from any number of IPs) and credential stuffing (many accounts
from one IP).

When Redis is unavailable
-------------------------
``fail_open=True`` (default): requests are allowed and a warning is logged at
most every 30 seconds. Availability wins over strict limits, because an outage
of a protective component should not become an outage of the whole API.
``fail_open=False``: requests get 503 instead. Choose this where abuse is
costlier than downtime.
"""

import logging
import time

from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse
from redis.exceptions import RedisError

from core.errors import error_response
from gateway.auth.models import Principal
from gateway.rate_limiting.algorithms import RateLimiter, RateLimitResult, seconds_ceil
from gateway.rate_limiting.identity import account_key, identity_key, ip_bucket
from gateway.rate_limiting.rates import Rate
from gateway.resilience.redis_guard import UNGUARDED, RedisGuard

logger = logging.getLogger(__name__)

FAILURE_LOG_INTERVAL_SECONDS = 30


class RateLimitExceeded(Exception):
    def __init__(self, result: RateLimitResult, scope: str, identifier: str = "") -> None:
        super().__init__(f"rate limit exceeded for {scope}")
        self.result = result
        self.scope = scope
        self.identifier = identifier  # e.g. "ip:203.0.113.9", "user:<id>", "key:<id>"


class RateLimiterUnavailable(Exception):
    """Redis is down and the limiter is configured to fail closed."""


def rate_limit_headers(result: RateLimitResult) -> dict[str, str]:
    # The widely deployed X-RateLimit-* convention (GitHub, Twitter/X, ...).
    # The IETF httpapi working group is standardising RateLimit / RateLimit-Policy.
    headers = {
        "X-RateLimit-Limit": str(result.limit),
        "X-RateLimit-Remaining": str(result.remaining),
        "X-RateLimit-Reset": str(seconds_ceil(result.reset_after)),
    }
    if not result.allowed:
        headers["Retry-After"] = str(max(seconds_ceil(result.retry_after), 1))
    return headers


class RateLimitService:
    def __init__(
        self,
        limiter: RateLimiter,
        *,
        key_prefix: str,
        anonymous: Rate,
        user: Rate,
        api_key: Rate,
        login_ip: Rate,
        login_account: Rate,
        register_ip: Rate,
        fail_open: bool,
        enabled: bool = True,
        guard: RedisGuard = UNGUARDED,
    ) -> None:
        self.limiter = limiter
        self.guard = guard
        self.key_prefix = key_prefix
        self.tiers = {"anonymous": anonymous, "user": user, "api_key": api_key}
        self.login_ip = login_ip
        self.login_account = login_account
        self.register_ip = register_ip
        self.fail_open = fail_open
        self.enabled = enabled
        self._last_failure_log = 0.0

    def _key(self, scope: str, identifier: str) -> str:
        return f"{self.key_prefix}:{self.limiter.algorithm}:{scope}:{identifier}"

    async def _hit(self, scope: str, identifier: str, rate: Rate) -> RateLimitResult | None:
        """Returns the decision, or None when limiting is off or Redis is down (fail-open)."""
        if not self.enabled:
            return None
        try:
            result = await self.guard.call(lambda: self.limiter.hit(self._key(scope, identifier), rate))
        except (RedisError, OSError) as exc:
            now = time.monotonic()
            if now - self._last_failure_log >= FAILURE_LOG_INTERVAL_SECONDS:
                self._last_failure_log = now
                mode = "allowing requests (fail-open)" if self.fail_open else "rejecting requests (fail-closed)"
                logger.warning("Rate limiter unavailable (%s); %s", type(exc).__name__, mode)
            if self.fail_open:
                return None
            raise RateLimiterUnavailable from exc
        if not result.allowed:
            raise RateLimitExceeded(result, scope, identifier)
        return result

    async def check_request(self, principal: Principal | None, ip: str) -> RateLimitResult | None:
        tier, identifier = identity_key(principal, ip)
        return await self._hit(tier, identifier, self.tiers[tier])

    async def check_login(self, ip: str, username: str) -> None:
        await self._hit("login-ip", f"ip:{ip_bucket(ip)}", self.login_ip)
        await self._hit("login-account", account_key(username), self.login_account)

    async def check_registration(self, ip: str) -> None:
        await self._hit("register", f"ip:{ip_bucket(ip)}", self.register_ip)


async def rate_limit_exceeded_handler(request: Request, exc: RateLimitExceeded) -> JSONResponse:
    wait = max(seconds_ceil(exc.result.retry_after), 1)
    logger.info("Rate limit exceeded (%s) on %s %s", exc.scope, request.method, request.url.path)
    return error_response(
        status.HTTP_429_TOO_MANY_REQUESTS,
        f"Rate limit exceeded. Try again in {wait} second{'s' if wait != 1 else ''}.",
        headers=rate_limit_headers(exc.result),
    )


async def limiter_unavailable_handler(request: Request, exc: RateLimiterUnavailable) -> JSONResponse:
    return error_response(
        status.HTTP_503_SERVICE_UNAVAILABLE, "Service temporarily unavailable", headers={"Retry-After": "5"}
    )


def register_rate_limit_handlers(app: FastAPI) -> None:
    app.add_exception_handler(RateLimitExceeded, rate_limit_exceeded_handler)
    app.add_exception_handler(RateLimiterUnavailable, limiter_unavailable_handler)
