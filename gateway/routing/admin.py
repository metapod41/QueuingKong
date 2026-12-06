"""Admin API for registering services at runtime.

WARNING: these endpoints are unauthenticated until Brick 3 adds an admin
role. Anyone who can reach them can point a prefix at an arbitrary URL, so
until then the gateway should only listen on a trusted interface (the default
is 127.0.0.1).
"""

from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Request, Response, status

from gateway.routing.models import ServiceRoute
from gateway.routing.registry import RouteConflictError, RouteNotFoundError, ServiceRegistry

router = APIRouter(prefix="/admin/services", tags=["admin: services"])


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
async def register_service(route: ServiceRoute, registry: Registry) -> ServiceRoute:
    try:
        return registry.register(route)
    except RouteConflictError as exc:
        raise HTTPException(status.HTTP_409_CONFLICT, str(exc)) from exc


@router.put("/{name}", response_model=ServiceRoute, summary="Create or replace a service")
async def replace_service(name: str, route: ServiceRoute, registry: Registry) -> ServiceRoute:
    if route.name != name:
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, "Body name must match the URL")
    try:
        return registry.register(route, replace=True)
    except RouteConflictError as exc:
        raise HTTPException(status.HTTP_409_CONFLICT, str(exc)) from exc


@router.delete("/{name}", status_code=status.HTTP_204_NO_CONTENT, summary="Deregister a service")
async def deregister_service(name: str, registry: Registry) -> Response:
    try:
        registry.deregister(name)
    except RouteNotFoundError as exc:
        raise HTTPException(status.HTTP_404_NOT_FOUND, str(exc)) from exc
    return Response(status_code=status.HTTP_204_NO_CONTENT)
