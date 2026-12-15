"""Recurring schedules: ``/schedules`` (your own) and ``/admin/schedules`` (everyone's).

A schedule submits its task again and again on its owner's behalf, so creating
one needs the same rights as submitting the task, and the scheduler checks
them again at every run. Another user's schedule answers 404. Changes are
audited: a schedule is standing authority that outlives the request.
"""

from datetime import UTC, datetime
from typing import Annotated, Any, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Path, Query, Request, Response, status
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, ValidationError
from redis.exceptions import RedisError

from gateway.auth.dependencies import CurrentPrincipal, require_roles
from gateway.auth.models import Principal, Role
from gateway.jobs import Cursor, JobList, Limit, invalid_payload
from gateway.queues import unavailable
from gateway.rate_limiting.dependencies import RateLimited
from job_queue.cron import InvalidCron
from job_queue.jobs import JobView
from job_queue.manager import QueueNotConfigured, TaskNotAllowed
from job_queue.messages import TASK_NAME, MessageTooLarge
from job_queue.registry import UnknownTaskError
from job_queue.schedule_manager import InvalidSchedule, ScheduleManager, TooManySchedules
from job_queue.schedule_store import DuplicateSchedule
from job_queue.scheduler import SchedulerInfo
from job_queue.schedules import Schedule, ScheduleView, UnknownTimeZone
from job_queue.store import Backlog, JobQuery

ScheduleId = Annotated[str, Path(pattern=r"^[0-9a-f]{32}$")]
NAME = r"^[^\x00-\x1f]+$"

router = APIRouter(prefix="/schedules", tags=["schedules"], dependencies=[RateLimited])
admin_router = APIRouter(
    prefix="/admin", tags=["admin: scheduling"], dependencies=[RateLimited, Depends(require_roles(Role.ADMIN))]
)


class ScheduleFields(BaseModel):
    model_config = ConfigDict(extra="forbid")  # a misspelled option must not be ignored silently

    payload: dict[str, Any] = Field(default_factory=dict)
    priority: Literal["high", "normal", "low"] | None = Field(default=None, description="Default: the task's")
    cron: str | None = Field(default=None, max_length=200, examples=["0 9 * * mon-fri"])
    interval_seconds: int | None = Field(default=None, ge=1, le=366 * 86_400)
    timezone: str = Field(default="UTC", min_length=1, max_length=64, description="IANA name; applies to cron")
    start_at: AwareDatetime | None = None
    end_at: AwareDatetime | None = None
    misfire_policy: Literal["run_once", "skip", "run_all"] = "run_once"
    allow_overlap: bool = Field(default=True, description="false: skip a run while the previous one is active")
    enabled: bool = True


class CreateSchedule(ScheduleFields):
    name: str = Field(min_length=1, max_length=100, pattern=NAME, examples=["nightly report"])
    task: str = Field(pattern=TASK_NAME.pattern, examples=["demo.echo"])


class UpdateSchedule(ScheduleFields):
    """Only the fields that are sent are changed."""

    name: str | None = Field(default=None, min_length=1, max_length=100, pattern=NAME)


class ScheduleDetail(ScheduleView):
    upcoming: list[datetime]  # the next few run times


class ScheduleList(BaseModel):
    items: list[ScheduleView]
    next_before_id: str | None


class SchedulerStatus(BaseModel):
    running: bool  # false: scheduled jobs wait until a scheduler is started
    schedulers: list[SchedulerInfo]
    backlog: Backlog


def get_schedules(request: Request) -> ScheduleManager:
    return request.app.state.schedules


Schedules = Annotated[ScheduleManager, Depends(get_schedules)]


def _detail(schedule: Schedule) -> ScheduleDetail:
    upcoming = schedule.upcoming(datetime.now(UTC), 5) if schedule.state == "active" else []
    return ScheduleDetail(**ScheduleView.of(schedule).model_dump(), upcoming=upcoming)


async def _visible(schedules: ScheduleManager, schedule_id: str, principal: Principal) -> Schedule:
    schedule = await schedules.store.get(schedule_id)
    if schedule is None or (schedule.owner_id != principal.user_id and Role.ADMIN not in principal.roles):
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"Schedule '{schedule_id}' not found")
    return schedule


async def _checked(call):  # noqa: ANN001, ANN202
    """Run a create or update and translate its errors. A payload error returns a response."""
    unprocessable = status.HTTP_422_UNPROCESSABLE_CONTENT
    try:
        return await call
    except ValidationError as exc:  # first: it is a ValueError too
        return invalid_payload(exc)
    except InvalidCron as exc:
        raise HTTPException(unprocessable, f"Invalid cron expression: {exc}") from None
    except (DuplicateSchedule, TooManySchedules) as exc:
        raise HTTPException(status.HTTP_409_CONFLICT, str(exc)) from None
    except (InvalidSchedule, UnknownTimeZone, UnknownTaskError) as exc:
        raise HTTPException(unprocessable, str(exc)) from None
    except TaskNotAllowed as exc:
        raise HTTPException(status.HTTP_403_FORBIDDEN, str(exc)) from None
    except MessageTooLarge as exc:
        raise HTTPException(status.HTTP_413_CONTENT_TOO_LARGE, f"Jobs are limited to {exc.limit} bytes") from None
    except QueueNotConfigured as exc:
        raise unavailable(str(exc)) from None


async def _audit(request: Request, action: str, schedule: Schedule, **details: Any) -> None:
    await request.app.state.audit.record(
        request, f"schedule.{action}", target_type="schedule", target_id=schedule.id,
        details={"name": schedule.name, "task": schedule.task} | details,
    )


@router.post("", response_model=ScheduleDetail, status_code=status.HTTP_201_CREATED, summary="Run a task repeatedly")
async def create_schedule(  # noqa: ANN201
    body: CreateSchedule, principal: CurrentPrincipal, schedules: Schedules, request: Request, response: Response
):
    result = await _checked(schedules.create(
        **body.model_dump(), owner_id=principal.user_id, caller_roles={str(r) for r in principal.roles}
    ))
    if isinstance(result, Response):
        return result
    await _audit(request, "create", result, timing=result.cron or f"every {result.interval_seconds}s")
    response.headers["Location"] = f"/schedules/{result.id}"
    return _detail(result)


@router.get("", response_model=ScheduleList, summary="Your schedules, newest first")
async def my_schedules(
    principal: CurrentPrincipal, schedules: Schedules, before_id: Cursor = None, limit: Limit = 50
) -> ScheduleList:
    items, cursor = await schedules.store.page(owner_id=principal.user_id, before_id=before_id, limit=limit)
    return ScheduleList(items=[ScheduleView.of(s) for s in items], next_before_id=cursor)


@router.get("/{schedule_id}", response_model=ScheduleDetail, summary="One schedule and its next run times")
async def get_schedule(schedule_id: ScheduleId, principal: CurrentPrincipal, schedules: Schedules) -> ScheduleDetail:
    return _detail(await _visible(schedules, schedule_id, principal))


@router.get("/{schedule_id}/jobs", response_model=JobList, summary="The jobs a schedule created, newest first")
async def schedule_jobs(
    schedule_id: ScheduleId, principal: CurrentPrincipal, schedules: Schedules, before_id: Cursor = None,
    limit: Limit = 50,
) -> JobList:
    await _visible(schedules, schedule_id, principal)
    items, cursor = await schedules.jobs.list(JobQuery(schedule_id=schedule_id, before_id=before_id, limit=limit))
    return JobList(items=[JobView.of(j) for j in items], next_before_id=cursor)


@router.patch("/{schedule_id}", response_model=ScheduleDetail, summary="Change, pause or resume a schedule")
async def update_schedule(  # noqa: ANN201
    schedule_id: ScheduleId, body: UpdateSchedule, principal: CurrentPrincipal, schedules: Schedules, request: Request
):
    schedule = await _visible(schedules, schedule_id, principal)
    changes = body.model_dump(exclude_unset=True)
    for name in ("name", "priority"):  # they can be changed but not removed
        if name in changes and changes[name] is None:
            raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, f"{name} can't be null")
    if not changes:
        return _detail(schedule)
    result = await _checked(schedules.update(schedule, changes, {str(r) for r in principal.roles}))
    if isinstance(result, Response):
        return result
    if result is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"Schedule '{schedule_id}' not found")
    await _audit(request, "update", result, changed=sorted(changes))
    return _detail(result)


@router.delete("/{schedule_id}", status_code=status.HTTP_204_NO_CONTENT, summary="Delete (its jobs are kept)")
async def delete_schedule(
    schedule_id: ScheduleId, principal: CurrentPrincipal, schedules: Schedules, request: Request
) -> Response:
    schedule = await _visible(schedules, schedule_id, principal)
    if await schedules.store.delete(schedule_id):
        await _audit(request, "delete", schedule)
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@admin_router.get("/schedules", response_model=ScheduleList, summary="All schedules, newest first")
async def all_schedules(
    schedules: Schedules, owner_id: Annotated[UUID | None, Query()] = None, before_id: Cursor = None,
    limit: Limit = 50,
) -> ScheduleList:
    items, cursor = await schedules.store.page(owner_id=owner_id, before_id=before_id, limit=limit)
    return ScheduleList(items=[ScheduleView.of(s) for s in items], next_before_id=cursor)


@admin_router.get("/scheduler", response_model=SchedulerStatus, summary="Running schedulers and overdue jobs")
async def scheduler_status(request: Request, schedules: Schedules) -> SchedulerStatus:
    try:
        running = await request.app.state.scheduler_registry.running()
    except (RedisError, OSError) as exc:
        raise unavailable("Scheduler status temporarily unavailable") from exc
    backlog = await schedules.jobs.store.backlog(datetime.now(UTC))
    return SchedulerStatus(running=bool(running), schedulers=running, backlog=backlog)
