"""Creating and changing recurring schedules: validation, limits, next run time."""

from collections.abc import Iterable
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from job_queue.cron import CronExpression
from job_queue.ids import new_job_id
from job_queue.jobs import Job, JobStatus
from job_queue.manager import QueueManager
from job_queue.messages import Priority
from job_queue.schedule_store import ScheduleStore
from job_queue.schedules import MisfirePolicy, Schedule, load_zone

TIMING = frozenset({"cron", "interval_seconds", "timezone", "start_at", "end_at"})


class InvalidSchedule(ValueError):
    pass


class TooManySchedules(Exception):
    def __init__(self, limit: int) -> None:
        super().__init__(f"you may have at most {limit} schedules")


class ScheduleManager:
    def __init__(self, store: ScheduleStore, jobs: QueueManager) -> None:
        self.store = store
        self.jobs = jobs
        self.settings = jobs.broker.settings

    def _validated(self, schedule: Schedule, now: datetime, *, retime: bool) -> Schedule:
        """Raises InvalidSchedule, InvalidCron, UnknownTimeZone or MessageTooLarge."""
        if (schedule.cron is None) == (schedule.interval_seconds is None):
            raise InvalidSchedule("give either cron or interval_seconds")
        minimum = self.settings.schedule_min_interval_seconds
        if schedule.interval_seconds is not None and schedule.interval_seconds < minimum:
            raise InvalidSchedule(f"interval_seconds must be at least {minimum}")
        if schedule.start_at and schedule.end_at and schedule.end_at <= schedule.start_at:
            raise InvalidSchedule("end_at must be after start_at")
        load_zone(schedule.timezone)
        if schedule.cron is not None:
            schedule = schedule.evolve(cron=CronExpression.parse(schedule.cron).text)
        # Every run carries this payload: check now that it fits into a message.
        self.jobs.message(Job(
            id=new_job_id(), task=schedule.task, queue=schedule.queue, priority=schedule.priority,
            status=JobStatus.SCHEDULED, payload=schedule.payload, created_at=now, submitted_by=schedule.owner_id,
            correlation_id=schedule.correlation_id,
        ))
        if retime:
            schedule = schedule.evolve(next_run_at=schedule.next_after(now))
            if schedule.next_run_at is None:
                raise InvalidSchedule("this schedule would never run (its end is before its next run)")
        return schedule

    async def create(
        self, *, name: str, task: str, payload: dict[str, Any] | None, owner_id: UUID | None,
        caller_roles: Iterable[str] | None, priority: Priority | None = None, cron: str | None = None,
        interval_seconds: int | None = None, timezone: str = "UTC", start_at: datetime | None = None,
        end_at: datetime | None = None, misfire_policy: MisfirePolicy = "run_once", allow_overlap: bool = True,
        enabled: bool = True,
    ) -> Schedule:
        """Also raises what submitting the task would: UnknownTaskError, TaskNotAllowed, ValidationError..."""
        definition, normalized = self.jobs.check(task, payload, caller_roles)
        now = datetime.now(UTC)
        schedule = self._validated(Schedule(
            id=new_job_id(), name=name, task=definition.name, queue=definition.queue,
            priority=priority or definition.priority, payload=normalized, created_at=now, cron=cron,
            interval_seconds=interval_seconds, timezone=timezone, start_at=start_at, end_at=end_at,
            misfire_policy=misfire_policy, allow_overlap=allow_overlap, enabled=enabled, owner_id=owner_id,
        ), now, retime=True)
        limit = self.settings.schedule_max_per_user
        if owner_id is not None and await self.store.count(owner_id) >= limit:
            raise TooManySchedules(limit)
        return await self.store.create(schedule)

    async def update(
        self, schedule: Schedule, changes: dict[str, Any], caller_roles: Iterable[str] | None
    ) -> Schedule | None:
        """Apply ``changes``. None if the schedule was deleted meanwhile.

        Switching between cron and interval_seconds drops the other. New timing,
        or resuming a paused schedule, continues from now: nothing from
        the past counts as missed.
        """
        changes = dict(changes)
        if changes.get("cron") is not None and "interval_seconds" not in changes:
            changes["interval_seconds"] = None
        if changes.get("interval_seconds") is not None and "cron" not in changes:
            changes["cron"] = None
        resumed = changes.get("enabled") is True and not schedule.enabled
        if "payload" in changes or resumed:
            payload = changes.get("payload", schedule.payload)
            _, changes["payload"] = self.jobs.check(schedule.task, payload, caller_roles)
        retime = resumed or bool(TIMING & changes.keys())
        now = datetime.now(UTC)
        updated = self._validated(schedule.evolve(**changes), now, retime=retime)
        if "cron" in changes:
            changes["cron"] = updated.cron
        if retime:
            changes["next_run_at"] = updated.next_run_at
        if resumed:
            changes["last_error"] = None
        return await self.store.update(schedule.id, changes, now)
