"""Queue endpoints on the gateway.

* ``POST /queues/{queue}/messages``: any authenticated caller submits a
  message (202 Accepted: it is queued, not yet processed).
* ``GET /admin/queues...``: admin-only inspection.

The job API with task registration and status tracking replaces raw message
submission in Brick 11.
"""

from datetime import datetime
from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Path, Query, Request, status
from pydantic import BaseModel, Field
from redis.exceptions import RedisError

from gateway.auth.dependencies import CurrentPrincipal, require_roles
from gateway.auth.models import Role
from gateway.rate_limiting.dependencies import RateLimited
from job_queue.broker import QueueFull
from job_queue.config import QUEUE_NAME
from job_queue.inspection import MalformedEntry, PendingMessage, QueuedMessage, QueueInspector, QueueStats
from job_queue.messages import TASK_NAME, MessageTooLarge
from job_queue.producer import QueueProducer, UnknownQueue

QueueName = Annotated[str, Path(pattern=QUEUE_NAME.pattern, max_length=48)]

router = APIRouter(prefix="/queues", tags=["queues"], dependencies=[RateLimited])
admin_router = APIRouter(
    prefix="/admin/queues",
    tags=["admin: queues"],
    dependencies=[RateLimited, Depends(require_roles(Role.ADMIN))],
)


class SubmitRequest(BaseModel):
    task: str = Field(pattern=TASK_NAME.pattern, examples=["demo.echo"])
    payload: dict[str, Any] = Field(default_factory=dict)


class SubmitResponse(BaseModel):
    message_id: str
    queue: str
    task: str
    stream_id: str
    enqueued_at: datetime
    correlation_id: str | None


def _unavailable(message: str) -> HTTPException:
    return HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, message, headers={"Retry-After": "5"})


def _reject_oversized(request: Request) -> None:
    # Refuse obviously oversized bodies from the header, before reading and
    # parsing them; the exact limit is checked on the encoded message.
    limit = request.app.state.queue_producer.broker.settings.max_message_bytes
    declared = request.headers.get("content-length")
    if declared and declared.isdigit() and int(declared) > limit * 2:
        raise HTTPException(status.HTTP_413_CONTENT_TOO_LARGE, f"Messages are limited to {limit} bytes")


@router.post(
    "/{queue}/messages",
    response_model=SubmitResponse,
    status_code=status.HTTP_202_ACCEPTED,
    dependencies=[Depends(_reject_oversized)],
    summary="Submit a message to a queue",
)
async def submit(queue: QueueName, body: SubmitRequest, principal: CurrentPrincipal, request: Request) -> SubmitResponse:
    producer: QueueProducer = request.app.state.queue_producer
    try:
        submitted = await producer.submit(queue, body.task, body.payload, submitted_by=str(principal.user_id))
    except UnknownQueue as exc:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"Queue '{queue}' does not exist") from exc
    except MessageTooLarge as exc:
        raise HTTPException(status.HTTP_413_CONTENT_TOO_LARGE, f"Messages are limited to {exc.limit} bytes") from exc
    except QueueFull as exc:
        raise _unavailable(f"Queue '{queue}' is full; retry later") from exc
    except (RedisError, OSError) as exc:
        raise _unavailable("Queue temporarily unavailable") from exc
    message = submitted.message
    return SubmitResponse(
        message_id=message.id, queue=queue, task=message.task, stream_id=submitted.stream_id,
        enqueued_at=message.created_at, correlation_id=message.correlation_id,
    )


def _inspector(request: Request, queue: str | None = None) -> QueueInspector:
    if queue is not None and queue not in request.app.state.queue_producer.queues:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"Queue '{queue}' does not exist")
    return request.app.state.queue_inspector


async def _inspect(call):  # noqa: ANN001, ANN202
    try:
        return await call
    except (RedisError, OSError) as exc:
        raise _unavailable("Queue temporarily unavailable") from exc


Count = Annotated[int, Query(ge=1, le=500)]


@admin_router.get("", response_model=list[QueueStats], summary="Every configured queue's state")
async def list_queues(request: Request) -> list[QueueStats]:
    inspector = _inspector(request)
    return [await _inspect(inspector.stats(q)) for q in request.app.state.queue_producer.queues]


@admin_router.get("/{queue}", response_model=QueueStats, summary="Depth, lag and consumers")
async def queue_stats(queue: QueueName, request: Request) -> QueueStats:
    return await _inspect(_inspector(request, queue).stats(queue))


@admin_router.get("/{queue}/messages", response_model=list[QueuedMessage], summary="Oldest messages (not consumed)")
async def peek(queue: QueueName, request: Request, count: Count = 20) -> list[QueuedMessage]:
    return await _inspect(_inspector(request, queue).peek(queue, count))


@admin_router.get("/{queue}/pending", response_model=list[PendingMessage], summary="Delivered, unacknowledged")
async def pending(queue: QueueName, request: Request, count: Count = 50) -> list[PendingMessage]:
    return await _inspect(_inspector(request, queue).pending(queue, count))


@admin_router.get("/{queue}/malformed", response_model=list[MalformedEntry], summary="Quarantined messages")
async def malformed(queue: QueueName, request: Request, count: Count = 20) -> list[MalformedEntry]:
    return await _inspect(_inspector(request, queue).malformed(queue, count))
