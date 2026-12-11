"""Durable storage for the service registry, and keeping every gateway in sync.

The in-memory ``ServiceRegistry`` stays the hot-path view: matching a request
to a route must never wait on a database. The store is the source of truth:

* Admin changes go to the store first (in a transaction that also bumps the
  registry revision), then the local registry is reloaded from it.
* Every gateway runs a ``RegistrySynchronizer`` that polls the revision (one
  tiny query every few seconds) and reloads only when it changed, so changes
  made through *any* instance reach all of them.
* On first start with an empty table, routes are seeded from
  ``GATEWAY_SERVICES``; after that the database wins.

Uniqueness of names and prefixes is enforced by the database, so two admins
registering the same prefix on two gateway instances can't both succeed.
"""

import asyncio
import contextlib
import logging
from typing import Protocol

from sqlalchemy import delete, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from database.models import GatewayConfigRow, ServiceRouteRow
from gateway.routing.models import ServiceRoute
from gateway.routing.registry import RouteConflictError, RouteNotFoundError, ServiceRegistry

logger = logging.getLogger(__name__)

REVISION_KEY = "service_registry"


class RouteStore(Protocol):
    async def load(self) -> tuple[int, list[ServiceRoute]]: ...
    async def revision(self) -> int: ...
    async def seed_if_empty(self, routes: list[ServiceRoute]) -> bool: ...
    async def create(self, route: ServiceRoute) -> None: ...
    async def put(self, route: ServiceRoute) -> None: ...
    async def delete(self, name: str) -> None: ...


class InMemoryRouteStore:
    def __init__(self) -> None:
        self._routes: dict[str, ServiceRoute] = {}
        self._revision = 0

    async def load(self) -> tuple[int, list[ServiceRoute]]:
        return self._revision, list(self._routes.values())

    async def revision(self) -> int:
        return self._revision

    async def seed_if_empty(self, routes: list[ServiceRoute]) -> bool:
        if self._routes:
            return False
        ServiceRegistry(routes)  # validates conflicts before storing anything
        self._routes = {route.name: route for route in routes}
        self._revision += 1
        return True

    def _check_prefix(self, route: ServiceRoute) -> None:
        for other in self._routes.values():
            if other.name != route.name and other.prefix == route.prefix:
                raise RouteConflictError(f"Prefix '{route.prefix}' is already used by service '{other.name}'")

    async def create(self, route: ServiceRoute) -> None:
        if route.name in self._routes:
            raise RouteConflictError(f"Service '{route.name}' is already registered")
        self._check_prefix(route)
        self._routes[route.name] = route
        self._revision += 1

    async def put(self, route: ServiceRoute) -> None:
        self._check_prefix(route)
        self._routes[route.name] = route
        self._revision += 1

    async def delete(self, name: str) -> None:
        if self._routes.pop(name, None) is None:
            raise RouteNotFoundError(f"Service '{name}' is not registered")
        self._revision += 1


def _conflict(exc: IntegrityError, route: ServiceRoute) -> RouteConflictError:
    # PostgreSQL names the constraint; SQLite names the column. Both mention "prefix".
    if "prefix" in str(exc.orig).lower():
        return RouteConflictError(f"Prefix '{route.prefix}' is already used by another service")
    return RouteConflictError(f"Service '{route.name}' is already registered")


class SqlRouteStore:
    def __init__(self, sessions: async_sessionmaker[AsyncSession]) -> None:
        self._sessions = sessions

    @staticmethod
    async def _bump(session: AsyncSession) -> None:
        """Increment the registry revision in the caller's transaction."""
        result = await session.execute(
            update(GatewayConfigRow)
            .where(GatewayConfigRow.key == REVISION_KEY)
            .values(revision=GatewayConfigRow.revision + 1)
        )
        if result.rowcount == 0:
            session.add(GatewayConfigRow(key=REVISION_KEY, value=None, revision=1))

    async def revision(self) -> int:
        async with self._sessions() as session:
            value = await session.scalar(select(GatewayConfigRow.revision).where(GatewayConfigRow.key == REVISION_KEY))
            return int(value or 0)

    async def load(self) -> tuple[int, list[ServiceRoute]]:
        # One transaction: the revision and the routes are a consistent snapshot.
        async with self._sessions.begin() as session:
            revision = await session.scalar(select(GatewayConfigRow.revision).where(GatewayConfigRow.key == REVISION_KEY))
            rows = await session.scalars(select(ServiceRouteRow).order_by(ServiceRouteRow.name))
            return int(revision or 0), [ServiceRoute.model_validate(row.definition) for row in rows]

    async def seed_if_empty(self, routes: list[ServiceRoute]) -> bool:
        ServiceRegistry(routes)  # validate before touching the database
        try:
            async with self._sessions.begin() as session:
                if await session.scalar(select(ServiceRouteRow.name).limit(1)) is not None:
                    return False
                for route in routes:
                    session.add(self._row(route))
                await self._bump(session)
                return True
        except IntegrityError:
            return False  # another gateway instance seeded first

    @staticmethod
    def _row(route: ServiceRoute) -> ServiceRouteRow:
        return ServiceRouteRow(name=route.name, prefix=route.prefix, definition=route.model_dump(mode="json"))

    async def create(self, route: ServiceRoute) -> None:
        try:
            async with self._sessions.begin() as session:
                session.add(self._row(route))
                await session.flush()
                await self._bump(session)
        except IntegrityError as exc:
            raise _conflict(exc, route) from exc

    async def put(self, route: ServiceRoute) -> None:
        try:
            async with self._sessions.begin() as session:
                existing = await session.get(ServiceRouteRow, route.name, with_for_update=True)
                if existing is None:
                    session.add(self._row(route))
                else:
                    existing.prefix = route.prefix
                    existing.definition = route.model_dump(mode="json")
                await session.flush()
                await self._bump(session)
        except IntegrityError as exc:
            raise _conflict(exc, route) from exc

    async def delete(self, name: str) -> None:
        async with self._sessions.begin() as session:
            result = await session.execute(delete(ServiceRouteRow).where(ServiceRouteRow.name == name))
            if result.rowcount == 0:
                raise RouteNotFoundError(f"Service '{name}' is not registered")
            await self._bump(session)


class RegistrySynchronizer:
    """Keeps this gateway's in-memory registry equal to the store."""

    def __init__(self, store: RouteStore, registry: ServiceRegistry, interval: float) -> None:
        self._store = store
        self._registry = registry
        self._interval = interval
        self._revision: int | None = None
        self._task: asyncio.Task[None] | None = None
        self._lock: asyncio.Lock | None = None
        self._lock_loop: asyncio.AbstractEventLoop | None = None

    async def reload(self) -> None:
        """Load the store and apply it, unless a newer revision is already applied.

        Reloads can overlap: the background loop and an admin request on the
        same gateway. Without care, a slow load of revision 4 could finish
        *after* a fast load of revision 5 and put old routes back. Loads are
        serialised by a lock, and a snapshot older than the applied one is
        discarded.
        """
        async with self._get_lock():
            revision, routes = await self._store.load()
            if self._revision is not None and revision < self._revision:
                return
            self._registry.replace_all(routes)
            self._revision = revision

    def _get_lock(self) -> asyncio.Lock:
        # asyncio locks belong to one event loop; the same app can be started
        # again on a new loop (tests, reloads), so make one per loop.
        loop = asyncio.get_running_loop()
        if self._lock is None or self._lock_loop is not loop:
            self._lock, self._lock_loop = asyncio.Lock(), loop
        return self._lock

    async def sync_once(self) -> bool:
        """Reload if the store changed since the last load. Returns True if it reloaded."""
        if await self._store.revision() == self._revision:
            return False
        await self.reload()
        logger.info("Service registry reloaded (revision %s, %d routes)", self._revision, len(self._registry.list()))
        return True

    async def _loop(self) -> None:
        while True:
            await asyncio.sleep(self._interval)
            try:
                await self.sync_once()
            except Exception:  # keep serving the last known registry
                logger.exception("Registry sync failed; keeping the current routes")

    def start(self) -> None:
        self._task = asyncio.create_task(self._loop(), name="registry-sync")

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None
