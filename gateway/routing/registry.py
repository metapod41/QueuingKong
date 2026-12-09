"""In-memory service registry with longest-prefix path matching.

The registry answers one question on every request: which service owns this
path? Prefixes match on whole path segments (``/api/users`` matches
``/api/users/7`` but not ``/api/usersx``), and the longest matching prefix
wins, so ``/api/users/admin`` can be routed separately from ``/api/users``.

Concurrency: every method is synchronous and runs on the event loop without
awaiting, so each call is atomic with respect to other requests. Routes are
immutable, so a request keeps the route it resolved even if that route is
replaced or removed while the request is in flight.

Registrations live in this process only. Persisting them and sharing them
between gateway instances is Brick 7's job.
"""

from collections.abc import Iterable
from dataclasses import dataclass

from gateway.routing.models import ServiceRoute


class RouteConflictError(Exception):
    """A route with the same name or prefix already exists."""


class RouteNotFoundError(Exception):
    """No route with the given name exists."""


@dataclass(frozen=True, slots=True)
class RouteMatch:
    route: ServiceRoute
    remainder: str  # raw (still percent-encoded) path after the prefix; "" or "/..."

    def url_for(self, instance_url: str) -> str:
        """Upstream URL without query string: the prefix replaced by the instance's path."""
        return instance_url + self.remainder

    @property
    def upstream_url(self) -> str:
        """URL on the route's first instance (convenient for single-instance routes)."""
        return self.url_for(self.route.instances[0].url)


class ServiceRegistry:
    def __init__(self, routes: Iterable[ServiceRoute] = ()) -> None:
        self._routes: dict[str, ServiceRoute] = {}
        for route in routes:
            self.register(route)

    def register(self, route: ServiceRoute, *, replace: bool = False) -> ServiceRoute:
        existing = self._routes.get(route.name)
        if existing is not None and not replace:
            raise RouteConflictError(f"Service '{route.name}' is already registered")

        for other in self._routes.values():
            if other.name != route.name and other.prefix == route.prefix:
                raise RouteConflictError(f"Prefix '{route.prefix}' is already used by service '{other.name}'")

        self._routes[route.name] = route
        return route

    def replace_all(self, routes: list[ServiceRoute]) -> None:
        """Swap in a complete new route set (validated first; atomic on the event loop)."""
        fresh = ServiceRegistry(routes)
        self._routes = fresh._routes

    def deregister(self, name: str) -> ServiceRoute:
        try:
            return self._routes.pop(name)
        except KeyError:
            raise RouteNotFoundError(f"Service '{name}' is not registered") from None

    def get(self, name: str) -> ServiceRoute | None:
        return self._routes.get(name)

    def list(self) -> list[ServiceRoute]:
        return sorted(self._routes.values(), key=lambda route: route.prefix)

    def resolve(self, raw_path: str) -> RouteMatch | None:
        """Return the route owning ``raw_path`` (percent-encoded, no query string).

        A linear scan is fine for tens of routes. With thousands, a trie keyed
        by path segment would make lookups proportional to the path's depth.
        """
        best: ServiceRoute | None = None
        for route in self._routes.values():
            prefix = route.prefix
            if raw_path == prefix or raw_path.startswith(prefix + "/"):
                if best is None or len(prefix) > len(best.prefix):
                    best = route
        if best is None:
            return None
        return RouteMatch(route=best, remainder=raw_path[len(best.prefix) :])
