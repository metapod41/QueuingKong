"""Admin inspection of the job queue's Redis streams (``GET /admin/queues...``).

Jobs are submitted through ``POST /jobs`` (gateway/jobs.py), which records
them before queueing; raw message submission was replaced in Brick 11.
"""

from typing import Annotated, Literal

from fastapi import APIRouter, Depends, HTTPException, Path, Query, Request, status
from redis.exceptions import RedisError

from gateway.auth.dependencies import require_roles
from gateway.auth.models import Role
from gateway.rate_limiting.dependencies import RateLimited
from job_queue.config import QUEUE_NAME
from job_queue.inspection import DelayedMessage, MalformedEntry, PendingMessage, QueuedMessage, QueueInspector, QueueStats
from job_queue.messages import PRIORITIES

QueueName = Annotated[str, Path(pattern=QUEUE_NAME.pattern, max_length=48)]
Lane = Annotated[Literal["high", "normal", "low"], Query(description="Priority lane")]
Count = Annotated[int, Query(ge=1, le=500)]

admin_router = APIRouter(
    prefix="/admin/queues",
    tags=["admin: queues"],
    dependencies=[RateLimited, Depends(require_roles(Role.ADMIN))],
)


def unavailable(message: str) -> HTTPException:
    return HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, message, headers={"Retry-After": "5"})


def _inspector(request: Request, queue: str | None = None) -> QueueInspector:
    if queue is not None and queue not in request.app.state.jobs.queues:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"Queue '{queue}' does not exist")
    return request.app.state.queue_inspector


async def _inspect(call):  # noqa: ANN001, ANN202
    try:
        return await call
    except (RedisError, OSError) as exc:
        raise unavailable("Queue temporarily unavailable") from exc


@admin_router.get("", response_model=list[QueueStats], summary="Every configured queue's lanes")
async def list_queues(request: Request) -> list[QueueStats]:
    inspector = _inspector(request)
    return [
        await _inspect(inspector.stats(queue, priority))
        for queue in request.app.state.jobs.queues
        for priority in PRIORITIES
    ]


@admin_router.get("/{queue}", response_model=QueueStats, summary="Depth, lag and consumers of one lane")
async def queue_stats(queue: QueueName, request: Request, priority: Lane = "normal") -> QueueStats:
    return await _inspect(_inspector(request, queue).stats(queue, priority))


@admin_router.get("/{queue}/messages", response_model=list[QueuedMessage], summary="Oldest messages (not consumed)")
async def peek(queue: QueueName, request: Request, count: Count = 20, priority: Lane = "normal") -> list[QueuedMessage]:
    return await _inspect(_inspector(request, queue).peek(queue, count, priority))


@admin_router.get("/{queue}/pending", response_model=list[PendingMessage], summary="Delivered, unacknowledged")
async def pending(
    queue: QueueName, request: Request, count: Count = 50, priority: Lane = "normal"
) -> list[PendingMessage]:
    return await _inspect(_inspector(request, queue).pending(queue, count, priority))


@admin_router.get("/{queue}/delayed", response_model=list[DelayedMessage], summary="Retries waiting for their time")
async def delayed(queue: QueueName, request: Request, count: Count = 20) -> list[DelayedMessage]:
    return await _inspect(_inspector(request, queue).delayed(queue, count))


@admin_router.get("/{queue}/malformed", response_model=list[MalformedEntry], summary="Quarantined messages")
async def malformed(queue: QueueName, request: Request, count: Count = 20) -> list[MalformedEntry]:
    return await _inspect(_inspector(request, queue).malformed(queue, count))
