"""Per-instance state (health, in-flight requests) and instance selection.

The pool is the single owner of "which instances may receive traffic":

* **Health** comes from active checks (``health.py`` polls each instance) and
  passive observations (a real request failed to connect or timed out).
  Thresholds add hysteresis: an instance is ejected only after
  ``unhealthy_threshold`` consecutive failures and readmitted only after
  ``healthy_threshold`` consecutive successful checks, so one dropped packet
  does not make it flap in and out of rotation.
* **In-flight** counts are incremented when a request is sent and decremented
  when its response has finished streaming (or failed), via a ``Lease``. They
  drive least-connections balancing and the per-route concurrency cap.

Instances start out healthy (optimistic): a newly registered service receives
traffic immediately, and active checks eject it within a few seconds if it is
actually down. All state is in this process: every gateway instance probes
and balances independently, as nginx and Envoy do.
"""

import logging
from dataclasses import dataclass, field
from datetime import UTC, datetime

from gateway.load_balancing.strategies import Strategy, create_strategy
from gateway.routing.models import ServiceRoute, UpstreamInstance

logger = logging.getLogger(__name__)


class NoHealthyInstanceError(Exception):
    def __init__(self, route_name: str) -> None:
        super().__init__(f"no healthy instances for '{route_name}'")
        self.route_name = route_name


@dataclass(slots=True)
class InstanceState:
    healthy: bool = True
    consecutive_failures: int = 0
    consecutive_successes: int = 0
    in_flight: int = 0
    total_requests: int = 0
    last_checked: datetime | None = None
    last_error: str | None = None


@dataclass(slots=True)
class Lease:
    """One in-flight request on one instance. ``release`` is idempotent."""

    pool: "UpstreamPool"
    route: ServiceRoute
    instance: UpstreamInstance
    released: bool = field(default=False)

    def release(self, *, connection_failed: bool = False, error: str | None = None) -> None:
        if self.released:
            return
        self.released = True
        state = self.pool.state(self.route.name, self.instance.url)
        state.in_flight = max(0, state.in_flight - 1)
        if connection_failed:
            self.pool.record_passive_failure(self.route, self.instance, error or "connection failed")


class UpstreamPool:
    def __init__(self, *, healthy_threshold: int, unhealthy_threshold: int, passive_checks: bool) -> None:
        self.healthy_threshold = healthy_threshold
        self.unhealthy_threshold = unhealthy_threshold
        # Passive ejection only makes sense if active checks can readmit the instance.
        self.passive_checks = passive_checks
        self._states: dict[tuple[str, str], InstanceState] = {}
        self._strategies: dict[str, tuple[tuple, Strategy]] = {}

    # --- State ----------------------------------------------------------------

    def state(self, route_name: str, url: str) -> InstanceState:
        return self._states.setdefault((route_name, url), InstanceState())

    def healthy_instances(self, route: ServiceRoute) -> list[UpstreamInstance]:
        return [instance for instance in route.instances if self.state(route.name, instance.url).healthy]

    def in_flight(self, route: ServiceRoute) -> int:
        return sum(self.state(route.name, instance.url).in_flight for instance in route.instances)

    def prune(self, routes: list[ServiceRoute]) -> None:
        """Forget instances and strategies of routes that were removed or changed."""
        live = {(route.name, instance.url) for route in routes for instance in route.instances}
        for key in [key for key in self._states if key not in live]:
            del self._states[key]
        names = {route.name for route in routes}
        for name in [name for name in self._strategies if name not in names]:
            del self._strategies[name]

    # --- Selection ------------------------------------------------------------

    def _strategy_for(self, route: ServiceRoute) -> Strategy:
        # A changed instance list or strategy (admin PUT) gets fresh balancer state.
        signature = (route.load_balancing, tuple((i.url, i.weight) for i in route.instances))
        cached = self._strategies.get(route.name)
        if cached is None or cached[0] != signature:
            cached = (signature, create_strategy(route.load_balancing))
            self._strategies[route.name] = cached
        return cached[1]

    def acquire(self, route: ServiceRoute, exclude: frozenset[str] | set[str] = frozenset()) -> Lease:
        """Pick an instance for one request and count it as in flight.

        ``exclude`` lists instances that already failed this request: a retry
        prefers a *different* healthy instance, and falls back to the same
        ones only if no other is available.
        """
        healthy = self.healthy_instances(route)
        if not healthy:
            raise NoHealthyInstanceError(route.name)
        candidates = [instance for instance in healthy if instance.url not in exclude] or healthy
        instance = self._strategy_for(route).pick(
            candidates, lambda i: self.state(route.name, i.url).in_flight
        )
        state = self.state(route.name, instance.url)
        state.in_flight += 1
        state.total_requests += 1
        return Lease(self, route, instance)

    # --- Health ---------------------------------------------------------------

    def record_check(self, route: ServiceRoute, instance: UpstreamInstance, ok: bool, error: str | None = None) -> None:
        state = self.state(route.name, instance.url)
        state.last_checked = datetime.now(UTC)
        if ok:
            state.consecutive_successes += 1
            state.consecutive_failures = 0
            state.last_error = None
            if not state.healthy and state.consecutive_successes >= self.healthy_threshold:
                state.healthy = True
                logger.warning("Instance %s of '%s' is healthy again", instance.url, route.name)
        else:
            self._record_failure(route, instance, state, error or "check failed")

    def record_passive_failure(self, route: ServiceRoute, instance: UpstreamInstance, error: str) -> None:
        if self.passive_checks:
            self._record_failure(route, instance, self.state(route.name, instance.url), f"request: {error}")

    def _record_failure(self, route: ServiceRoute, instance: UpstreamInstance, state: InstanceState, error: str) -> None:
        state.consecutive_failures += 1
        state.consecutive_successes = 0
        state.last_error = error
        if state.healthy and state.consecutive_failures >= self.unhealthy_threshold:
            state.healthy = False
            logger.warning("Instance %s of '%s' is unhealthy (%s); removed from rotation", instance.url, route.name, error)

    def snapshot(self, route: ServiceRoute) -> list[dict]:
        rows = []
        for instance in route.instances:
            state = self.state(route.name, instance.url)
            rows.append(
                {
                    "url": instance.url,
                    "weight": instance.weight,
                    "healthy": state.healthy,
                    "in_flight": state.in_flight,
                    "total_requests": state.total_requests,
                    "consecutive_failures": state.consecutive_failures,
                    "last_checked": state.last_checked,
                    "last_error": state.last_error,
                }
            )
        return rows
