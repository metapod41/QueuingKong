"""Recurring schedules: when they fire, and what a late scheduler does about it.

A schedule creates one ordinary job per occurrence. This module is pure
calculation (no clock, no database): given a schedule row and "now",
:func:`plan` returns the jobs to create and the row's new state. The store
runs it inside one transaction, so a schedule can't advance without its jobs
existing, or the reverse.

Missed occurrences (the scheduler was down, or the database was): what should
happen to the runs that didn't is a property of the work, so each schedule
chooses (``misfire_policy``):

* ``run_once`` (default): one run now, however many were missed. Right for
  "bring it up to date" work: syncs, reports, cleanups.
* ``skip``: nothing; wait for the next one. Right when a late run is useless
  or harmful (a 9 a.m. reminder at 5 p.m.). An occurrence at most
  ``QUEUE_SCHEDULE_MISFIRE_GRACE_SECONDS`` late still counts as on time.
* ``run_all``: one run per missed occurrence (``ctx.scheduled_for`` says which),
  up to ``QUEUE_SCHEDULE_MAX_CATCHUP``, newest kept. Right when every period
  needs its own run (hourly billing).
"""

from collections.abc import Iterator
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta, tzinfo
from itertools import islice
from typing import Any, Literal
from uuid import UUID
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import BaseModel

from job_queue.config import QueueSettings
from job_queue.cron import CronExpression
from job_queue.ids import new_job_id
from job_queue.jobs import Job, JobStatus
from job_queue.messages import Priority
from job_queue.registry import TaskRegistry

MisfirePolicy = Literal["run_once", "skip", "run_all"]
MISFIRE_POLICIES: tuple[MisfirePolicy, ...] = ("run_once", "skip", "run_all")
# An outage can span any number of occurrences; counting stops here.
MAX_COUNTED = 10_000


class UnknownTimeZone(ValueError):
    pass


def load_zone(name: str) -> tzinfo:
    """UTC always works; other names need the system's (or the ``tzdata`` package's) zone data."""
    if name == "UTC":
        return UTC
    try:
        return ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError, OSError):  # OSError: a directory such as "America"
        raise UnknownTimeZone(f"unknown time zone {name!r}; use an IANA name such as Europe/Berlin") from None


@dataclass(frozen=True, slots=True)
class Schedule:
    id: str
    name: str
    task: str
    queue: str
    priority: Priority
    payload: dict[str, Any]
    created_at: datetime
    cron: str | None = None  # exactly one of cron and interval_seconds
    interval_seconds: int | None = None
    timezone: str = "UTC"  # cron only
    start_at: datetime | None = None
    end_at: datetime | None = None
    misfire_policy: MisfirePolicy = "run_once"
    allow_overlap: bool = True
    enabled: bool = True
    next_run_at: datetime | None = None  # None: nothing left to run
    owner_id: UUID | None = None
    # Tracking
    last_run_at: datetime | None = None  # the occurrence last turned into a job
    last_job_id: str | None = None
    runs: int = 0  # jobs created
    missed: int = 0  # occurrences dropped because the scheduler was late
    skipped: int = 0  # occurrences dropped because the previous run was still active
    last_error: str | None = None  # why the scheduler disabled it
    updated_at: datetime | None = field(default=None)

    def evolve(self, **changes: Any) -> "Schedule":
        return replace(self, **changes)

    @property
    def state(self) -> str:
        if not self.enabled:
            return "paused"
        return "active" if self.next_run_at is not None else "finished"

    @property
    def correlation_id(self) -> str:
        return f"schedule-{self.id}"  # on every job it creates: one search finds them all in the logs

    # --- Timing -------------------------------------------------------------------------

    @property
    def _anchor(self) -> datetime:
        return self.start_at or self.created_at

    def _next(self, after: datetime) -> datetime | None:
        if self.cron is not None:
            return CronExpression.parse(self.cron).next_after(after, load_zone(self.timezone))
        # Multiples of the interval from a fixed anchor, so lateness never accumulates.
        step = timedelta(seconds=self.interval_seconds)
        first = 0 if self.start_at is not None else 1
        return self._anchor + step * max((after - self._anchor) // step + 1, first)

    def next_after(self, moment: datetime) -> datetime | None:
        """The first occurrence after ``moment``, within the start and end dates."""
        if self.start_at is not None and self.start_at > moment:
            moment = self.start_at - timedelta(microseconds=1)  # one exactly at start_at counts
        upcoming = self._next(moment)
        return upcoming if upcoming is not None and (self.end_at is None or upcoming <= self.end_at) else None

    def _backwards(self, moment: datetime) -> Iterator[datetime]:
        if self.cron is not None:
            yield from CronExpression.parse(self.cron).backwards(moment, load_zone(self.timezone))
            return
        step = timedelta(seconds=self.interval_seconds)
        for index in range((moment - self._anchor) // step, -1, -1):
            yield self._anchor + step * index

    def due(self, now: datetime) -> list[datetime]:
        """Occurrences from ``next_run_at`` up to ``now``, newest first (at most MAX_COUNTED)."""
        if self.next_run_at is None:
            return []
        found = []
        for moment in islice(self._backwards(min(now, self.end_at or now)), MAX_COUNTED):
            if moment < self.next_run_at:
                break
            found.append(moment)
        return found

    def upcoming(self, after: datetime, count: int) -> list[datetime]:
        moments: list[datetime] = []
        while len(moments) < count and (following := self.next_after(moments[-1] if moments else after)):
            moments.append(following)
        return moments


@dataclass(frozen=True, slots=True)
class Plan:
    jobs: list[Job]
    changes: dict[str, Any]  # new values for the schedule's row


def plan(
    schedule: Schedule, now: datetime, *, owner_roles: frozenset[str] | None, previous_active: bool,
    registry: TaskRegistry, settings: QueueSettings,
) -> Plan:
    """What to do with a schedule that is due. ``owner_roles`` is None if the owner is gone or disabled."""
    # A schedule acts for its owner long after they created it, so their rights
    # are checked again every time, not only at creation.
    if owner_roles is None:
        return Plan([], {"enabled": False, "last_error": "the owner's account is disabled or deleted"})
    task = registry.get(schedule.task) if schedule.task in registry else None
    if task is not None and task.roles and not task.roles & owner_roles:
        return Plan([], {"enabled": False, "last_error": f"the owner may no longer submit {schedule.task}"})

    occurrences = schedule.due(now)
    if schedule.misfire_policy == "run_all":
        run = occurrences[: settings.schedule_max_catchup][::-1]
    elif schedule.misfire_policy == "skip":
        grace = timedelta(seconds=settings.schedule_misfire_grace_seconds)
        run = [o for o in occurrences[:1] if now - o <= grace]
    else:
        run = occurrences[:1]
    missed = len(occurrences) - len(run)
    skipped = 0
    if not schedule.allow_overlap and run:
        allowed = [] if previous_active else run[-1:]
        skipped, run = len(run) - len(allowed), allowed

    attempts = task.retry_policy(settings).max_attempts if task is not None else 1
    jobs = [
        Job(
            id=new_job_id(), task=schedule.task, queue=schedule.queue, priority=schedule.priority,
            status=JobStatus.SCHEDULED, payload=schedule.payload, created_at=now, scheduled_for=moment,
            schedule_id=schedule.id, submitted_by=schedule.owner_id, correlation_id=schedule.correlation_id,
            max_attempts=attempts,
        )
        for moment in run
    ]
    changes: dict[str, Any] = {
        "next_run_at": schedule.next_after(now), "runs": schedule.runs + len(jobs),
        "missed": schedule.missed + missed, "skipped": schedule.skipped + skipped, "last_error": None,
    }
    if jobs:
        changes |= {"last_run_at": jobs[-1].scheduled_for, "last_job_id": jobs[-1].id}
    return Plan(jobs, changes)


class ScheduleView(BaseModel):
    """A schedule as the API returns it."""

    id: str
    name: str
    task: str
    queue: str
    priority: str
    payload: dict[str, Any]
    cron: str | None
    interval_seconds: int | None
    timezone: str
    start_at: datetime | None
    end_at: datetime | None
    misfire_policy: str
    allow_overlap: bool
    enabled: bool
    state: str  # active, paused, finished
    next_run_at: datetime | None
    last_run_at: datetime | None
    last_job_id: str | None
    runs: int
    missed: int
    skipped: int
    last_error: str | None
    owner_id: UUID | None
    created_at: datetime
    updated_at: datetime | None

    @classmethod
    def of(cls, schedule: Schedule) -> "ScheduleView":
        return cls.model_validate(schedule, from_attributes=True)
