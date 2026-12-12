"""Admin API for registering services at runtime.

Changes are written to the route store (PostgreSQL in production) in one
transaction, then this gateway's registry is reloaded from it; other gateway
instances pick the change up through their registry synchronizer.

Every endpoint requires the ``admin`` role: whoever controls the registry
controls where all traffic goes.
"""

from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Request, Response, status
from pydantic import BaseModel

from gateway.auth.dependencies import require_roles
from gateway.auth.models import Role
from gateway.rate_limiting.dependencies import RateLimited
from gateway.routing.models import ServiceRoute
from gateway.routing.registry import RouteConflictError, RouteNotFoundError, ServiceRegistry

router = APIRouter(
    prefix="/admin/services",
    tags=["admin: services"],
    dependencies=[RateLimited, Depends(require_roles(Role.ADMIN))],
)


class InstanceStatus(BaseModel):
    url: str
    weight: int
    healthy: bool
    in_flight: int
    total_requests: int
    consecutive_failures: int
    last_checked: datetime | None
    last_error: str | None


def get_registry(request: Request) -> ServiceRegistry:
    return request.app.state.service_registry


Registry = Annotated[ServiceRegistry, Depends(get_registry)]


@router.get("", response_model=list[ServiceRoute], summary="List registered services")
async def list_services(registry: Registry) -> list[ServiceRoute]:
    return registry.list()


@router.get("/{name}", response_model=ServiceRoute, summary="Get one registered service")
async def get_service(name: str, registry: Registry) -> ServiceRoute:
    route = registry.get(name)
    if route is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"Service '{name}' is not registered")
    return route


@router.post("", response_model=ServiceRoute, status_code=status.HTTP_201_CREATED, summary="Register a service")
async def register_service(route: ServiceRoute, request: Request) -> ServiceRoute:
    try:
        await request.app.state.route_store.create(route)  # the database decides conflicts
    except RouteConflictError as exc:
        raise HTTPException(status.HTTP_409_CONFLICT, str(exc)) from exc
    await request.app.state.registry_sync.reload()
    await request.app.state.audit.record(
        request, "service.create", target_type="service", target_id=route.name,
        details={"definition": route.model_dump(mode="json")},
    )
    return route


@router.get("/{name}/instances", response_model=list[InstanceStatus], summary="Instance health and load")
async def service_instances(name: str, registry: Registry, request: Request) -> list[InstanceStatus]:
    route = registry.get(name)
    if route is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"Service '{name}' is not registered")
    return [InstanceStatus(**row) for row in request.app.state.pool.snapshot(route)]


@router.put("/{name}", response_model=ServiceRoute, summary="Create or replace a service")
async def replace_service(name: str, route: ServiceRoute, request: Request) -> ServiceRoute:
    if route.name != name:
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, "Body name must match the URL")
    try:
        await request.app.state.route_store.put(route)
    except RouteConflictError as exc:
        raise HTTPException(status.HTTP_409_CONFLICT, str(exc)) from exc
    await request.app.state.registry_sync.reload()
    # Responses cached from the old definition (other upstream, other policy) are now suspect.
    await request.app.state.cache.invalidate(name)
    await request.app.state.audit.record(
        request, "service.replace", target_type="service", target_id=name,
        details={"definition": route.model_dump(mode="json")},
    )
    return route


@router.delete("/{name}", status_code=status.HTTP_204_NO_CONTENT, summary="Deregister a service")
async def deregister_service(name: str, request: Request) -> Response:
    try:
        await request.app.state.route_store.delete(name)
    except RouteNotFoundError as exc:
        raise HTTPException(status.HTTP_404_NOT_FOUND, str(exc)) from exc
    await request.app.state.registry_sync.reload()
    await request.app.state.cache.invalidate(name)
    await request.app.state.audit.record(request, "service.delete", target_type="service", target_id=name)
    return Response(status_code=status.HTTP_204_NO_CONTENT)
