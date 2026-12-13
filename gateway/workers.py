"""Worker management: ``/admin/workers`` (admin role).

Commands are delivered through Redis and applied by the worker on its next
heartbeat, so they answer 202 Accepted (asked for, not yet done). Each action
is recorded in the audit log.
"""

from typing import Annotated, Literal

from fastapi import APIRouter, Depends, HTTPException, Path, Request, Response, status
from pydantic import BaseModel
from redis.exceptions import RedisError

from gateway.auth.dependencies import require_roles
from gateway.auth.models import Role
from gateway.queues import unavailable
from gateway.rate_limiting.dependencies import RateLimited
from job_queue.workers import WORKER_ID, WorkerRegistry, WorkerStatus

WorkerId = Annotated[str, Path(pattern=WORKER_ID)]

router = APIRouter(
    prefix="/admin/workers",
    tags=["admin: workers"],
    dependencies=[RateLimited, Depends(require_roles(Role.ADMIN))],
)


class CommandAccepted(BaseModel):
    worker: str
    command: str
    applies_within_seconds: float  # the heartbeat interval


def _registry(request: Request) -> WorkerRegistry:
    return request.app.state.worker_registry


async def _call(coroutine):  # noqa: ANN001, ANN202
    try:
        return await coroutine
    except (RedisError, OSError) as exc:
        raise unavailable("Worker registry temporarily unavailable") from exc


async def _existing(registry: WorkerRegistry, worker_id: str) -> WorkerStatus:
    worker = await _call(registry.get(worker_id))
    if worker is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"Worker '{worker_id}' is not registered")
    return worker


@router.get("", response_model=list[WorkerStatus], summary="Registered workers and their health")
async def list_workers(request: Request) -> list[WorkerStatus]:
    return await _call(_registry(request).list())


@router.get("/{worker_id}", response_model=WorkerStatus, summary="One worker")
async def get_worker(worker_id: WorkerId, request: Request) -> WorkerStatus:
    return await _existing(_registry(request), worker_id)


@router.post(
    "/{worker_id}/{command}",
    response_model=CommandAccepted,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Pause, resume or drain (gracefully stop) a worker",
)
async def command_worker(
    worker_id: WorkerId, command: Literal["pause", "resume", "drain"], request: Request
) -> CommandAccepted:
    registry = _registry(request)
    worker = await _existing(registry, worker_id)
    if worker.health != "healthy":
        raise HTTPException(status.HTTP_409_CONFLICT, f"Worker '{worker_id}' is not heartbeating; it can't take commands")
    await _call(registry.send_command(worker_id, command))
    await request.app.state.audit.record(request, f"worker.{command}", target_type="worker", target_id=worker_id)
    return CommandAccepted(
        worker=worker_id, command=command, applies_within_seconds=registry.settings.worker_heartbeat_seconds
    )


@router.delete("/{worker_id}", status_code=status.HTTP_204_NO_CONTENT, summary="Forget a stale worker")
async def remove_worker(worker_id: WorkerId, request: Request) -> Response:
    registry = _registry(request)
    worker = await _existing(registry, worker_id)
    if worker.health == "healthy":
        raise HTTPException(status.HTTP_409_CONFLICT, f"Worker '{worker_id}' is alive; drain it instead")
    await _call(registry.remove(worker_id))
    await request.app.state.audit.record(request, "worker.remove", target_type="worker", target_id=worker_id)
    return Response(status_code=status.HTTP_204_NO_CONTENT)
