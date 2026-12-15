"""The dead-letter queue: jobs that failed for good (``/admin/dead-letters``, admin role).

A job lands here when it fails permanently or uses up its attempts. An
administrator looks at why, fixes the cause, and then requeues it (with the
same or a corrected payload) or discards it. Every action is audited; a
corrected payload is noted in the audit log but not copied into it.
"""

from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response, status
from pydantic import BaseModel, Field, ValidationError

from gateway.auth.dependencies import require_roles
from gateway.auth.models import Role
from gateway.jobs import Cursor, JobId, JobList, Jobs, Limit, invalid_payload
from gateway.queues import unavailable
from gateway.rate_limiting.dependencies import RateLimited
from job_queue.jobs import JobView
from job_queue.manager import EnqueueFailed, NotRequeueable
from job_queue.messages import MessageTooLarge
from job_queue.registry import UnknownTaskError
from job_queue.store import DeadLetterGroup, JobQuery

router = APIRouter(
    prefix="/admin/dead-letters",
    tags=["admin: dead letters"],
    dependencies=[RateLimited, Depends(require_roles(Role.ADMIN))],
)

Task = Annotated[str | None, Query(max_length=100)]
ErrorType = Annotated[str | None, Query(max_length=200)]


class RequeueRequest(BaseModel):
    payload: dict[str, Any] | None = None  # None: run with the original payload


class BulkRequeueRequest(BaseModel):
    """At least one filter, so nobody requeues everything by accident."""

    task: str | None = None
    error_type: str | None = None
    limit: int = Field(default=100, ge=1, le=200)


class BulkRequeueResult(BaseModel):
    requeued: list[str]
    skipped: dict[str, str]  # job id -> why


@router.get("", response_model=JobList, summary="Dead-lettered jobs, newest first")
async def list_dead_letters(
    jobs: Jobs, task: Task = None, error_type: ErrorType = None, before_id: Cursor = None, limit: Limit = 50
) -> JobList:
    items, cursor = await jobs.list(
        JobQuery(dead_lettered=True, task=task, error_type=error_type, before_id=before_id, limit=limit)
    )
    return JobList(items=[JobView.of(j) for j in items], next_before_id=cursor)


@router.get("/stats", response_model=list[DeadLetterGroup], summary="Counts by task and error")
async def dead_letter_stats(jobs: Jobs) -> list[DeadLetterGroup]:
    return await jobs.store.dead_letter_groups()


@router.post(
    "/requeue", response_model=BulkRequeueResult, status_code=status.HTTP_202_ACCEPTED,
    summary="Requeue many, by task and/or error type",
)
async def requeue_many(body: BulkRequeueRequest, jobs: Jobs, request: Request) -> BulkRequeueResult:
    if body.task is None and body.error_type is None:
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, "Give a task, an error_type, or both")
    items, _ = await jobs.list(
        JobQuery(dead_lettered=True, task=body.task, error_type=body.error_type, limit=body.limit)
    )
    result = BulkRequeueResult(requeued=[], skipped={})
    for job in reversed(items):  # oldest of the selection first
        try:
            await jobs.requeue(job.id)
            result.requeued.append(job.id)
        except EnqueueFailed:
            result.skipped[job.id] = "could not be queued"
            break  # the queue is full or down: the rest would fail the same way
        except (NotRequeueable, UnknownTaskError, MessageTooLarge) as exc:
            result.skipped[job.id] = str(exc)
        except ValidationError:
            result.skipped[job.id] = "payload is no longer valid for this task"
    await request.app.state.audit.record(
        request, "job.requeue_many", target_type="task", target_id=body.task,
        details={"error_type": body.error_type, "requeued": len(result.requeued), "skipped": len(result.skipped)},
    )
    return result


@router.post(
    "/{job_id}/requeue", response_model=JobView, status_code=status.HTTP_202_ACCEPTED,
    summary="Run a failed job again, optionally with a corrected payload",
)
async def requeue(job_id: JobId, jobs: Jobs, request: Request, body: RequeueRequest | None = None):  # noqa: ANN201
    payload = body.payload if body else None
    try:
        job = await jobs.requeue(job_id, payload)
    except NotRequeueable as exc:
        raise HTTPException(status.HTTP_409_CONFLICT, str(exc)) from None
    except UnknownTaskError as exc:
        raise HTTPException(status.HTTP_409_CONFLICT, str(exc)) from None
    except ValidationError as exc:
        return invalid_payload(exc)
    except MessageTooLarge as exc:
        raise HTTPException(status.HTTP_413_CONTENT_TOO_LARGE, f"Jobs are limited to {exc.limit} bytes") from None
    except EnqueueFailed as exc:
        raise unavailable("The job could not be queued; it is still in the dead-letter queue") from exc
    if job is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"Job '{job_id}' not found")
    await request.app.state.audit.record(
        request, "job.requeue", target_type="job", target_id=job_id,
        details={"task": job.task, "payload_changed": payload is not None},
    )
    return JobView.of(job)


@router.delete("/{job_id}", status_code=status.HTTP_204_NO_CONTENT, summary="Discard (the job stays failed)")
async def discard(job_id: JobId, jobs: Jobs, request: Request) -> Response:
    job = await jobs.discard(job_id)
    if job is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"Job '{job_id}' is not in the dead-letter queue")
    await request.app.state.audit.record(
        request, "job.discard", target_type="job", target_id=job_id, details={"task": job.task}
    )
    return Response(status_code=status.HTTP_204_NO_CONTENT)
