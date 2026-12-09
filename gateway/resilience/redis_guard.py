"""A circuit breaker around Redis.

Measured in Brick 4: with Redis hung, every request still waited the full
Redis socket timeout (~0.5 s) before failing open. The guard counts Redis
availability failures and, once the breaker opens, skips Redis entirely:
callers get an immediate ``RedisCircuitOpen``. It subclasses ``RedisError``,
so the existing fail-open handling in the rate limiter, cache and abuse
detector treats it exactly like an outage, only without the wait.

Only *availability* errors count: connection errors, timeouts and socket
errors. A ``ResponseError`` (say, a script bug) says nothing about whether
Redis is up, so it passes through without tripping the breaker.
"""

from collections.abc import Awaitable, Callable
from typing import TypeVar

from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import RedisError
from redis.exceptions import TimeoutError as RedisTimeoutError

from gateway.resilience.circuit_breaker import CircuitBreaker, CircuitOpenError

T = TypeVar("T")

_UNAVAILABLE = (RedisConnectionError, RedisTimeoutError, OSError)


class RedisCircuitOpen(RedisError):
    """Redis is being skipped because its circuit breaker is open."""


class RedisGuard:
    def __init__(self, breaker: CircuitBreaker | None = None) -> None:
        self.breaker = breaker

    async def call(self, operation: Callable[[], Awaitable[T]]) -> T:
        if self.breaker is None:
            return await operation()
        try:
            permit = self.breaker.acquire()
        except CircuitOpenError as exc:
            raise RedisCircuitOpen(f"Redis circuit open; retry in {exc.retry_after:.1f}s") from None
        try:
            result = await operation()
        except _UNAVAILABLE:
            permit.failure()
            raise
        except BaseException:
            permit.ignore()
            raise
        permit.success()
        return result


UNGUARDED = RedisGuard()
