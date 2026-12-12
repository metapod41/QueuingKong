"""Admin endpoints for traffic management: response cache, abuse blocks, circuit breakers."""

import asyncio

from fastapi import APIRouter, Depends, HTTPException, Request, Response, status
from pydantic import BaseModel

from gateway.auth.dependencies import require_roles
from gateway.auth.models import Role
from gateway.rate_limiting.dependencies import RateLimited

router = APIRouter(prefix="/admin", tags=["admin: traffic"], dependencies=[RateLimited, Depends(require_roles(Role.ADMIN))])


class BlockedSubject(BaseModel):
    subject: str
    remaining_seconds: int


@router.delete("/cache/{route_name}", status_code=status.HTTP_204_NO_CONTENT, summary="Invalidate a route's cache")
async def invalidate_cache(route_name: str, request: Request) -> Response:
    if request.app.state.service_registry.get(route_name) is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"Service '{route_name}' is not registered")
    if await request.app.state.cache.invalidate(route_name) is None:
        raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, "Cache store unavailable")
    await request.app.state.audit.record(request, "cache.invalidate", target_type="service", target_id=route_name)
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.get("/blocks", response_model=list[BlockedSubject], summary="Currently blocked clients")
async def list_blocks(request: Request) -> list[BlockedSubject]:
    return [BlockedSubject(**row) for row in await request.app.state.abuse.list_blocked()]


@router.delete("/blocks/{subject:path}", status_code=status.HTTP_204_NO_CONTENT, summary="Lift a block")
async def unblock(subject: str, request: Request) -> Response:
    if not await request.app.state.abuse.unblock(subject):
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"'{subject}' is not blocked")
    await request.app.state.audit.record(request, "block.remove", target_type="subject", target_id=subject[:128])
    return Response(status_code=status.HTTP_204_NO_CONTENT)


class CircuitStatus(BaseModel):
    name: str
    state: str
    consecutive_failures: int
    window_calls: int
    window_failure_rate: float
    retry_after_seconds: float
    current_recovery_timeout_seconds: float
    times_opened: int


@router.get("/circuits", response_model=list[CircuitStatus], summary="Circuit breaker states")
async def list_circuits(request: Request) -> list[CircuitStatus]:
    """Breakers appear once their route has received traffic; 'redis' guards the shared Redis."""
    return [CircuitStatus(**row) for row in request.app.state.resilience.snapshot()]


@router.post("/circuits/{name}/reset", response_model=CircuitStatus, summary="Force a circuit closed")
async def reset_circuit(name: str, request: Request) -> CircuitStatus:
    breaker = request.app.state.resilience.get(name)
    if breaker is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"No circuit named '{name}'")
    breaker.reset()
    await request.app.state.audit.record(request, "circuit.reset", target_type="circuit", target_id=name)
    return CircuitStatus(**breaker.snapshot())


@router.get("/runtime", summary="Concurrency, event-loop and connection-pool state")
async def runtime(request: Request) -> dict:
    """A live view of this gateway process (each instance reports its own)."""
    state = request.app.state
    settings = state.settings
    flights = state.pipeline.flights
    return {
        "admission": state.admission.snapshot(),
        "event_loop": state.loop_monitor.snapshot() if state.loop_monitor else None,
        "request_coalescing": flights.snapshot() if flights else None,
        "upstream_pool": {
            "client_shards": len(state.proxy.clients),
            "max_connections": settings.upstream_max_connections,
            "max_keepalive_connections": settings.upstream_max_keepalive_connections,
            "keepalive_expiry_seconds": settings.upstream_keepalive_expiry_seconds,
            "in_flight_by_service": {
                route.name: state.pool.in_flight(route) for route in state.service_registry.list()
            },
        },
        "usage_buffer": {"pending": state.usage.pending, "dropped": state.usage.dropped},
        "background_tasks": sorted(
            t.get_name() for t in asyncio.all_tasks() if not t.get_name().startswith(("Task-", "anyio"))
        ),
    }
