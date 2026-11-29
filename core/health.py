"""Health endpoints shared by every application.

``GET /health``        Liveness: the process is up and serving requests.
``GET /health/ready``  Readiness: the process's dependencies are usable.

These answer different questions. A process can be alive while a dependency it
needs is down; restarting it would not help, but it should not receive
traffic. In Brick 1 nothing has dependencies yet, so readiness has no checks.
Later bricks register checks for Redis and PostgreSQL, and the gateway's load
balancer (Brick 5) polls these endpoints.
"""

import logging
import time
from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, datetime
from typing import Literal

from fastapi import APIRouter
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from core import __version__
from core.config import BaseServiceSettings

logger = logging.getLogger(__name__)

ReadinessCheck = Callable[[], Awaitable[bool]]


class HealthResponse(BaseModel):
    status: Literal["ok"]
    service: str
    version: str
    environment: str
    uptime_seconds: float
    timestamp: datetime


class ReadinessResponse(BaseModel):
    status: Literal["ready", "not_ready"]
    service: str
    checks: dict[str, bool]


def create_health_router(
    settings: BaseServiceSettings,
    readiness_checks: Mapping[str, ReadinessCheck] | None = None,
) -> APIRouter:
    router = APIRouter(prefix="/health", tags=["health"])
    checks = dict(readiness_checks or {})
    started_at = time.monotonic()  # monotonic: unaffected by wall-clock changes

    @router.get("", response_model=HealthResponse, summary="Liveness probe")
    async def liveness() -> HealthResponse:
        return HealthResponse(
            status="ok",
            service=settings.service_name,
            version=__version__,
            environment=settings.environment,
            uptime_seconds=round(time.monotonic() - started_at, 3),
            timestamp=datetime.now(UTC),
        )

    @router.get(
        "/ready",
        response_model=ReadinessResponse,
        responses={503: {"model": ReadinessResponse}},
        summary="Readiness probe",
    )
    async def readiness() -> JSONResponse:
        results: dict[str, bool] = {}
        for name, check in checks.items():
            try:
                results[name] = bool(await check())
            except Exception:
                # A failing check must report "not ready", never crash the probe.
                logger.exception("Readiness check %r raised", name)
                results[name] = False

        ready = all(results.values())
        body = ReadinessResponse(
            status="ready" if ready else "not_ready",
            service=settings.service_name,
            checks=results,
        )
        return JSONResponse(status_code=200 if ready else 503, content=body.model_dump())

    return router
