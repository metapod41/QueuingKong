"""Load-balancing strategies.

Each strategy picks one instance from the *healthy* candidates. They keep a
little state (a counter, running weights) per route and run synchronously on
the event loop without awaiting, so a pick is atomic with respect to other
requests in this gateway process.

* Round robin: each instance in turn. Ignores weights and load.
* Smooth weighted round robin (nginx's algorithm): traffic in proportion to
  weight, *interleaved* rather than in clumps. Weights 5:1:1 give
  a a b a c a a, not a a a a a b c, so no instance gets a burst.
* Least connections: the instance with the fewest in-flight requests
  relative to its weight. Adapts to slow requests and uneven instance speed,
  which counting requests cannot see. In-flight counts are local to this
  gateway process: each gateway balances its own traffic, like nginx.
"""

from collections.abc import Callable, Sequence
from typing import Protocol

from gateway.routing.models import LoadBalancingStrategy, UpstreamInstance

InFlight = Callable[[UpstreamInstance], int]


class Strategy(Protocol):
    def pick(self, candidates: Sequence[UpstreamInstance], in_flight: InFlight) -> UpstreamInstance: ...


class RoundRobin:
    def __init__(self) -> None:
        self._next = 0

    def pick(self, candidates: Sequence[UpstreamInstance], in_flight: InFlight) -> UpstreamInstance:
        chosen = candidates[self._next % len(candidates)]
        self._next += 1
        return chosen


class SmoothWeightedRoundRobin:
    """Every pick: each candidate's running weight grows by its weight; the
    largest wins and gives back the total. Over one cycle (sum of weights
    picks) each instance is chosen exactly ``weight`` times, spread evenly."""

    def __init__(self) -> None:
        self._current: dict[str, int] = {}

    def pick(self, candidates: Sequence[UpstreamInstance], in_flight: InFlight) -> UpstreamInstance:
        urls = {instance.url for instance in candidates}
        # An instance that left the candidate set (unhealthy) restarts from 0
        # when it returns, instead of carrying a stale advantage.
        self._current = {url: weight for url, weight in self._current.items() if url in urls}

        total = 0
        best: UpstreamInstance | None = None
        for instance in candidates:
            self._current[instance.url] = self._current.get(instance.url, 0) + instance.weight
            total += instance.weight
            if best is None or self._current[instance.url] > self._current[best.url]:
                best = instance
        assert best is not None
        self._current[best.url] -= total
        return best


class LeastConnections:
    """Fewest in-flight requests per unit of weight; ties rotate, so equal
    instances share idle traffic instead of the first one taking all of it."""

    def __init__(self) -> None:
        self._tie_breaker = 0

    def pick(self, candidates: Sequence[UpstreamInstance], in_flight: InFlight) -> UpstreamInstance:
        scores = [(in_flight(instance) / instance.weight, instance) for instance in candidates]
        lowest = min(score for score, _ in scores)
        tied = [instance for score, instance in scores if score == lowest]
        chosen = tied[self._tie_breaker % len(tied)]
        self._tie_breaker += 1
        return chosen


STRATEGIES: dict[LoadBalancingStrategy, type[Strategy]] = {
    "round_robin": RoundRobin,
    "weighted_round_robin": SmoothWeightedRoundRobin,
    "least_connections": LeastConnections,
}


def create_strategy(name: LoadBalancingStrategy) -> Strategy:
    return STRATEGIES[name]()
