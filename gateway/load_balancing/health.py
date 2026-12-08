"""Active health checks: poll every instance's health endpoint on a timer.

Each instance is probed at ``<scheme>://<host>:<port><health_check_path>``
(``/health`` by default, the liveness endpoint every QueuingKong service
exposes). Any 2xx is a success; anything else, including timeouts and
refused connections, is a failure. All probes of one round run concurrently,
so one hung instance delays nothing but its own result.
"""

import asyncio
import contextlib
import logging
from urllib.parse import urlsplit

import httpx

from gateway.load_balancing.pool import UpstreamPool
from gateway.routing.models import ServiceRoute, UpstreamInstance
from gateway.routing.registry import ServiceRegistry

logger = logging.getLogger(__name__)

USER_AGENT = "QueuingKong-HealthCheck/1"


def health_url(instance: UpstreamInstance, route: ServiceRoute) -> str:
    parts = urlsplit(instance.url)
    return f"{parts.scheme}://{parts.netloc}{route.health_check_path}"


class HealthChecker:
    def __init__(
        self,
        client: httpx.AsyncClient,
        registry: ServiceRegistry,
        pool: UpstreamPool,
        *,
        interval: float,
        timeout: float,
    ) -> None:
        self._client = client
        self._registry = registry
        self._pool = pool
        self._interval = interval
        self._timeout = httpx.Timeout(timeout)
        self._task: asyncio.Task[None] | None = None

    async def check(self, route: ServiceRoute, instance: UpstreamInstance) -> bool:
        try:
            response = await self._client.get(
                health_url(instance, route), timeout=self._timeout, headers={"User-Agent": USER_AGENT}
            )
            ok, error = response.is_success, None if response.is_success else f"HTTP {response.status_code}"
        except httpx.HTTPError as exc:
            ok, error = False, type(exc).__name__
        self._pool.record_check(route, instance, ok, error)
        return ok

    async def run_once(self) -> None:
        routes = self._registry.list()
        self._pool.prune(routes)
        await asyncio.gather(*(self.check(route, instance) for route in routes for instance in route.instances))

    async def _loop(self) -> None:
        while True:
            try:
                await self.run_once()
            except Exception:  # a bug in one round must not stop all future checks
                logger.exception("Health check round failed")
            await asyncio.sleep(self._interval)

    def start(self) -> None:
        self._task = asyncio.create_task(self._loop(), name="upstream-health-checks")

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None
