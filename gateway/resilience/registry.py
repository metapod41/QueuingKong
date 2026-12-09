"""One circuit breaker and one retry budget per route, plus named extras (Redis).

Breakers are per *service* (route), not per instance: per-instance failures
are already handled by health checks and ejection (Brick 5). A route breaker
catches what instance health cannot: every instance failing together, e.g.
because they share a broken database. State lives in this gateway process.
Each gateway decides independently, as Hystrix and Resilience4j do.

Changing a route's breaker or retry settings (admin PUT) starts fresh state.
"""

import time
from collections.abc import Callable

from gateway.resilience.circuit_breaker import BreakerSettings, CircuitBreaker
from gateway.resilience.retry import RetryBudget, RetrySettings
from gateway.routing.models import ServiceRoute


def breaker_settings(route: ServiceRoute) -> BreakerSettings:
    cb = route.circuit_breaker
    return BreakerSettings(
        failure_threshold=cb.failure_threshold,
        failure_rate_threshold=cb.failure_rate_threshold,
        window_size=cb.window_size,
        minimum_calls=cb.minimum_calls,
        recovery_timeout=cb.recovery_timeout_seconds,
        max_recovery_timeout=cb.max_recovery_timeout_seconds,
        half_open_max_calls=cb.half_open_max_calls,
        success_threshold=cb.success_threshold,
    )


def retry_settings(route: ServiceRoute, retries_enabled: bool = True) -> RetrySettings:
    r = route.retry
    return RetrySettings(
        attempts=r.attempts if retries_enabled else 1,
        backoff_initial_ms=r.backoff_initial_ms,
        backoff_max_ms=r.backoff_max_ms,
        retry_on_status=frozenset(r.retry_on_status),
        budget_ratio=r.budget_ratio,
        budget_min_per_window=r.budget_min_per_window,
    )


class ResilienceRegistry:
    def __init__(
        self,
        *,
        breakers_enabled: bool = True,
        retries_enabled: bool = True,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.breakers_enabled = breakers_enabled
        self.retries_enabled = retries_enabled
        self._clock = clock
        self._breakers: dict[str, tuple[object, CircuitBreaker]] = {}
        self._budgets: dict[str, tuple[object, RetryBudget]] = {}
        self._extra: dict[str, CircuitBreaker] = {}

    def add_breaker(self, breaker: CircuitBreaker) -> CircuitBreaker:
        """Register a non-route breaker (e.g. Redis) so it shows up in admin listings."""
        self._extra[breaker.name] = breaker
        return breaker

    def breaker_for(self, route: ServiceRoute) -> CircuitBreaker | None:
        if not self.breakers_enabled or not route.circuit_breaker.enabled:
            return None
        config = route.circuit_breaker
        cached = self._breakers.get(route.name)
        if cached is None or cached[0] != config:
            cached = (config, CircuitBreaker(route.name, breaker_settings(route), self._clock))
            self._breakers[route.name] = cached
        return cached[1]

    def budget_for(self, route: ServiceRoute) -> RetryBudget:
        config = route.retry
        cached = self._budgets.get(route.name)
        if cached is None or cached[0] != config:
            budget = RetryBudget(config.budget_ratio, config.budget_min_per_window, clock=self._clock)
            cached = (config, budget)
            self._budgets[route.name] = cached
        return cached[1]

    def retry_settings_for(self, route: ServiceRoute) -> RetrySettings:
        return retry_settings(route, self.retries_enabled)

    def get(self, name: str) -> CircuitBreaker | None:
        if name in self._extra:
            return self._extra[name]
        cached = self._breakers.get(name)
        return cached[1] if cached else None

    def snapshot(self) -> list[dict]:
        breakers = [b for _, b in self._breakers.values()] + list(self._extra.values())
        return sorted((b.snapshot() for b in breakers), key=lambda row: row["name"])
