"""The job API.

* ``GET /tasks``: the tasks this deployment can run, with their payload schemas.
* ``POST /jobs``: submit a job (202 Accepted, ``Location: /jobs/{id}``).
* ``POST /jobs`` with ``delay_seconds`` or ``run_at``: the same, for later.
* ``POST /jobs/{id}/cancel``: cancel a waiting job, stop a running one.
* ``GET /jobs`` and ``GET /jobs/{id}``: your own jobs and their status.
* ``GET /admin/jobs``, ``/admin/jobs/stats``, ``/admin/jobs/{id}``: everyone's (admin role).

Another user's job answers 404, not 403, so job ids can't be probed.
"""

from datetime import UTC, datetime, timedelta
from typing import Annotated, Any, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Path, Query, Request, Response, status
from pydantic import AwareDatetime, BaseModel, Field, ValidationError, model_validator

from core.errors import error_response
from gateway.auth.dependencies import CurrentPrincipal, require_roles
from gateway.auth.models import Principal, Role
from gateway.queues import unavailable
from gateway.rate_limiting.dependencies import RateLimited
from job_queue.jobs import Job, JobFailure, JobStatus, JobView
from job_queue.manager import (
    EnqueueFailed,
    InvalidRunTime,
    NotCancellable,
    QueueManager,
    QueueNotConfigured,
    TaskNotAllowed,
)
from job_queue.messages import TASK_NAME, MessageTooLarge
from job_queue.registry import UnknownTaskError
from job_queue.store import JobQuery, JobStats

JobId = Annotated[str, Path(pattern=r"^[0-9a-f]{32}$")]
Limit = Annotated[int, Query(ge=1, le=200)]
Cursor = Annotated[str | None, Query(pattern=r"^[0-9a-f]{32}$", description="next_before_id of the previous page")]

router = APIRouter(tags=["jobs"], dependencies=[RateLimited])
admin_router = APIRouter(
    prefix="/admin/jobs", tags=["admin: jobs"], dependencies=[RateLimited, Depends(require_roles(Role.ADMIN))]
)


class SubmitJob(BaseModel):
    task: str = Field(pattern=TASK_NAME.pattern, examples=["demo.echo"])
    payload: dict[str, Any] = Field(default_factory=dict, examples=[{"text": "hello"}])
    priority: Literal["high", "normal", "low"] | None = Field(default=None, description="Default: the task's")
    delay_seconds: float | None = Field(default=None, gt=0, le=3660 * 86_400, description="Run this much later")
    run_at: AwareDatetime | None = Field(default=None, description="Run at this time (with a UTC offset)")

    @model_validator(mode="after")
    def _one_time(self) -> "SubmitJob":
        if self.delay_seconds is not None and self.run_at is not None:
            raise ValueError("give delay_seconds or run_at, not both")
        return self


class TaskInfo(BaseModel):
    name: str
    description: str
    queue: str
    priority: str
    timeout_seconds: float | None
    roles: list[str]  # empty: any authenticated caller
    max_attempts: int  # failed executions before the job is given up on
    payload_schema: dict[str, Any]


class JobList(BaseModel):
    items: list[JobView]
    next_before_id: str | None


def get_jobs(request: Request) -> QueueManager:
    return request.app.state.jobs


Jobs = Annotated[QueueManager, Depends(get_jobs)]


def _is_admin(principal: Principal) -> bool:
    return Role.ADMIN in principal.roles


def _reject_oversized(request: Request) -> None:
    # Refuse obviously oversized bodies from the header, before parsing them.
    limit = request.app.state.jobs.broker.settings.max_message_bytes
    declared = request.headers.get("content-length")
    if declared and declared.isdigit() and int(declared) > limit * 2:
        raise HTTPException(status.HTTP_413_CONTENT_TOO_LARGE, f"Jobs are limited to {limit} bytes")


def invalid_payload(exc: ValidationError) -> Response:
    # Where and why, never the submitted values (they may be sensitive).
    details = [
        {"location": ["body", "payload", *err["loc"]], "message": err["msg"], "type": err["type"]}
        for err in exc.errors()
    ]
    return error_response(status.HTTP_422_UNPROCESSABLE_CONTENT, "Invalid payload for this task", details)


@router.get("/tasks", response_model=list[TaskInfo], summary="Tasks you can submit")
async def list_tasks(principal: CurrentPrincipal, jobs: Jobs) -> list[TaskInfo]:
    roles = {str(r) for r in principal.roles}
    return [
        TaskInfo(
            name=t.name, description=t.description, queue=t.queue, priority=t.priority,
            timeout_seconds=t.timeout_seconds, roles=sorted(t.roles), payload_schema=t.schema(),
            max_attempts=t.retry_policy(jobs.broker.settings).max_attempts,
        )
        for t in jobs.registry.all()
        if not t.roles or t.roles & roles
    ]


@router.post(
    "/jobs",
    response_model=JobView,
    status_code=status.HTTP_202_ACCEPTED,
    dependencies=[Depends(_reject_oversized)],
    summary="Submit a job",
)
async def submit_job(body: SubmitJob, principal: CurrentPrincipal, jobs: Jobs, response: Response):  # noqa: ANN201
    run_at = body.run_at
    if body.delay_seconds is not None:
        run_at = datetime.now(UTC) + timedelta(seconds=body.delay_seconds)
    try:
        job = await jobs.submit(
            body.task, body.payload, priority=body.priority, submitted_by=principal.user_id,
            caller_roles={str(r) for r in principal.roles}, run_at=run_at,
        )
    except InvalidRunTime as exc:
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, str(exc)) from None
    except UnknownTaskError:
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, f"Task '{body.task}' is not registered") from None
    except TaskNotAllowed:
        raise HTTPException(status.HTTP_403_FORBIDDEN, f"You may not submit task '{body.task}'") from None
    except ValidationError as exc:
        return invalid_payload(exc)
    except MessageTooLarge as exc:
        raise HTTPException(status.HTTP_413_CONTENT_TOO_LARGE, f"Jobs are limited to {exc.limit} bytes") from None
    except QueueNotConfigured as exc:
        raise unavailable(str(exc)) from None
    except EnqueueFailed as exc:
        return error_response(
            status.HTTP_503_SERVICE_UNAVAILABLE, "The job was recorded but could not be queued; retry later",
            {"job_id": exc.job.id, "status": exc.job.status.value}, headers={"Retry-After": "5"},
        )
    response.headers["Location"] = f"/jobs/{job.id}"
    return JobView.of(job)


async def _visible_job(jobs: QueueManager, job_id: str, principal: Principal) -> Job:
    job = await jobs.get(job_id)
    if job is None or (job.submitted_by != principal.user_id and not _is_admin(principal)):
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"Job '{job_id}' not found")
    return job


@router.get("/jobs/{job_id}", response_model=JobView, summary="One of your jobs")
async def get_job(job_id: JobId, principal: CurrentPrincipal, jobs: Jobs) -> JobView:
    return JobView.of(await _visible_job(jobs, job_id, principal))


@router.get("/jobs/{job_id}/failures", response_model=list[JobFailure], summary="Every failed attempt, oldest first")
async def job_failures(job_id: JobId, principal: CurrentPrincipal, jobs: Jobs) -> list[JobFailure]:
    await _visible_job(jobs, job_id, principal)
    return await jobs.failures(job_id)


@router.post("/jobs/{job_id}/cancel", response_model=JobView, summary="Cancel a waiting job, or stop a running one")
async def cancel_job(
    job_id: JobId, principal: CurrentPrincipal, jobs: Jobs, request: Request, response: Response
) -> JobView:
    """200: cancelled. 202: it is running and has been asked to stop (async tasks
    stop within about a second; a sync task has to cooperate, or it completes)."""
    await _visible_job(jobs, job_id, principal)
    try:
        job = await jobs.cancel(job_id)
    except NotCancellable as exc:
        raise HTTPException(status.HTTP_409_CONFLICT, str(exc)) from None
    if job is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"Job '{job_id}' not found")
    if job.status is not JobStatus.CANCELLED:
        response.status_code = status.HTTP_202_ACCEPTED
    if job.submitted_by != principal.user_id:  # an administrator stopped someone else's work
        await request.app.state.audit.record(
            request, "job.cancel", target_type="job", target_id=job_id, details={"task": job.task})
    return JobView.of(job)


@router.get("/jobs", response_model=JobList, summary="Your jobs, newest first")
async def my_jobs(
    principal: CurrentPrincipal,
    jobs: Jobs,
    status_filter: Annotated[JobStatus | None, Query(alias="status")] = None,
    task: Annotated[str | None, Query(max_length=100)] = None,
    before_id: Cursor = None,
    limit: Limit = 50,
) -> JobList:
    items, cursor = await jobs.list(JobQuery(
        status=status_filter, task=task, submitted_by=principal.user_id, before_id=before_id, limit=limit
    ))
    return JobList(items=[JobView.of(j) for j in items], next_before_id=cursor)


@admin_router.get("", response_model=JobList, summary="All jobs, newest first")
async def all_jobs(
    jobs: Jobs,
    status_filter: Annotated[JobStatus | None, Query(alias="status")] = None,
    task: Annotated[str | None, Query(max_length=100)] = None,
    queue: Annotated[str | None, Query(max_length=48)] = None,
    submitted_by: UUID | None = None,
    before_id: Cursor = None,
    limit: Limit = 50,
) -> JobList:
    items, cursor = await jobs.list(JobQuery(
        status=status_filter, task=task, queue=queue, submitted_by=submitted_by, before_id=before_id, limit=limit
    ))
    return JobList(items=[JobView.of(j) for j in items], next_before_id=cursor)


@admin_router.get("/stats", response_model=JobStats, summary="Job counts by status and task")
async def job_stats(jobs: Jobs) -> JobStats:
    return await jobs.stats()


@admin_router.get("/{job_id}", response_model=JobView, summary="Any job")
async def admin_get_job(job_id: JobId, jobs: Jobs) -> JobView:
    job = await jobs.get(job_id)
    if job is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"Job '{job_id}' not found")
    return JobView.of(job)
