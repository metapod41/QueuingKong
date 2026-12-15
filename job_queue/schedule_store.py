"""Storage for recurring schedules (PostgreSQL; in memory for development and tests).

``fire_due`` is the heart: in one transaction it locks due schedules
(``FOR UPDATE SKIP LOCKED``, so several schedulers share the work), asks the
planner what to do, inserts the jobs and moves each schedule to its next time.
Either all of that is committed or none of it, and a unique index on
(schedule, occurrence) backs it up: one occurrence can't become two jobs.
"""

import logging
from collections.abc import Callable
from datetime import datetime
from typing import Any, Protocol
from uuid import UUID

from sqlalchemy import delete, func, insert, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from database.models import JobRow, ScheduleRow, UserRow
from job_queue.jobs import Job, JobStatus
from job_queue.schedules import Plan, Schedule
from job_queue.store import InMemoryJobStore, job_values

logger = logging.getLogger(__name__)

# (schedule, roles of its owner or None, whether an earlier run is still active) -> what to do
Planner = Callable[[Schedule, frozenset[str] | None, bool], Plan]
Page = tuple[list[Schedule], str | None]

_ACTIVE = [s.value for s in JobStatus if not s.terminal]


class DuplicateSchedule(ValueError):
    def __init__(self, name: str) -> None:
        super().__init__(f"you already have a schedule named '{name}'")


class ScheduleStore(Protocol):
    async def create(self, schedule: Schedule) -> Schedule: ...
    async def get(self, schedule_id: str) -> Schedule | None: ...
    async def page(self, *, owner_id: UUID | None = None, before_id: str | None = None, limit: int = 50) -> Page: ...
    async def count(self, owner_id: UUID) -> int: ...
    async def update(self, schedule_id: str, changes: dict[str, Any], at: datetime) -> Schedule | None: ...
    async def delete(self, schedule_id: str) -> bool: ...
    async def fire_due(self, now: datetime, limit: int, planner: Planner) -> tuple[int, list[Job]]: ...


def _plan(planner: Planner, schedule: Schedule, roles: frozenset[str] | None, active: bool) -> Plan:
    try:
        return planner(schedule, roles, active)
    except Exception as exc:  # e.g. its time zone no longer exists: one bad schedule must not stop the others
        logger.exception("Schedule %s can't be planned; disabling it", schedule.id)
        return Plan([], {"enabled": False, "last_error": f"{type(exc).__name__}: {exc}"[:500]})


class InMemoryScheduleStore:
    """Development and tests. Owners' accounts aren't checked again (it can't see them)."""

    def __init__(self, jobs: InMemoryJobStore) -> None:
        self._jobs = jobs
        self._schedules: dict[str, Schedule] = {}

    def _check_name(self, schedule: Schedule) -> None:
        if schedule.owner_id is not None and any(
            s.id != schedule.id and s.owner_id == schedule.owner_id and s.name == schedule.name
            for s in self._schedules.values()
        ):
            raise DuplicateSchedule(schedule.name)

    async def create(self, schedule: Schedule) -> Schedule:
        self._check_name(schedule)
        self._schedules[schedule.id] = schedule = schedule.evolve(updated_at=schedule.created_at)
        return schedule

    async def get(self, schedule_id: str) -> Schedule | None:
        return self._schedules.get(schedule_id)

    async def page(self, *, owner_id: UUID | None = None, before_id: str | None = None, limit: int = 50) -> Page:
        found = [
            s for s in sorted(self._schedules.values(), key=lambda s: s.id, reverse=True)
            if (owner_id is None or s.owner_id == owner_id) and (before_id is None or s.id < before_id)
        ]
        return found[:limit], (found[limit - 1].id if len(found) > limit else None)

    async def count(self, owner_id: UUID) -> int:
        return sum(s.owner_id == owner_id for s in self._schedules.values())

    async def update(self, schedule_id: str, changes: dict[str, Any], at: datetime) -> Schedule | None:
        current = self._schedules.get(schedule_id)
        if current is None:
            return None
        updated = current.evolve(**changes, updated_at=at)
        self._check_name(updated)
        self._schedules[schedule_id] = updated
        return updated

    async def delete(self, schedule_id: str) -> bool:
        if self._schedules.pop(schedule_id, None) is None:
            return False
        self._jobs.unlink_schedule(schedule_id)
        return True

    async def fire_due(self, now: datetime, limit: int, planner: Planner) -> tuple[int, list[Job]]:
        due = sorted(
            (s for s in self._schedules.values() if s.enabled and s.next_run_at and s.next_run_at <= now),
            key=lambda s: s.next_run_at,
        )[:limit]
        created = []
        for schedule in due:
            plan = _plan(planner, schedule, frozenset({"admin", "user"}), self._jobs.schedule_is_active(schedule.id))
            created += [await self._jobs.create(job) for job in plan.jobs]
            self._schedules[schedule.id] = schedule.evolve(**plan.changes, updated_at=now)
        return len(due), created


_COLUMNS = [c.name for c in ScheduleRow.__table__.columns]


def _schedule(row: ScheduleRow) -> Schedule:
    return Schedule(**{name: getattr(row, name) for name in _COLUMNS})


def _is_duplicate_name(exc: IntegrityError) -> bool:
    text = str(exc.orig)
    return "uq_schedules_owner_id_name" in text or "schedules.owner_id, schedules.name" in text  # PostgreSQL, SQLite


class SqlScheduleStore:
    def __init__(self, sessions: async_sessionmaker[AsyncSession]) -> None:
        self._sessions = sessions

    async def create(self, schedule: Schedule) -> Schedule:
        schedule = schedule.evolve(updated_at=schedule.created_at)
        try:
            async with self._sessions.begin() as session:
                await session.execute(
                    insert(ScheduleRow).values(**{name: getattr(schedule, name) for name in _COLUMNS})
                )
        except IntegrityError as exc:
            if not _is_duplicate_name(exc):
                raise
            raise DuplicateSchedule(schedule.name) from None
        return schedule

    async def get(self, schedule_id: str) -> Schedule | None:
        async with self._sessions() as session:
            row = await session.get(ScheduleRow, schedule_id)
            return _schedule(row) if row else None

    async def page(self, *, owner_id: UUID | None = None, before_id: str | None = None, limit: int = 50) -> Page:
        statement = select(ScheduleRow).order_by(ScheduleRow.id.desc()).limit(limit + 1)
        if owner_id is not None:
            statement = statement.where(ScheduleRow.owner_id == owner_id)
        if before_id is not None:
            statement = statement.where(ScheduleRow.id < before_id)
        async with self._sessions() as session:
            found = [_schedule(row) for row in await session.scalars(statement)]
        return found[:limit], (found[limit - 1].id if len(found) > limit else None)

    async def count(self, owner_id: UUID) -> int:
        statement = select(func.count()).select_from(ScheduleRow).where(ScheduleRow.owner_id == owner_id)
        async with self._sessions() as session:
            return await session.scalar(statement) or 0

    async def update(self, schedule_id: str, changes: dict[str, Any], at: datetime) -> Schedule | None:
        # Only the changed columns, so an edit doesn't undo counters the scheduler just wrote.
        statement = (
            update(ScheduleRow).where(ScheduleRow.id == schedule_id)
            .values(**changes, updated_at=at).returning(ScheduleRow)
        )
        try:
            async with self._sessions.begin() as session:
                row = (await session.execute(statement)).scalar_one_or_none()
                return _schedule(row) if row else None
        except IntegrityError as exc:
            if not _is_duplicate_name(exc):
                raise
            raise DuplicateSchedule(changes["name"]) from None

    async def delete(self, schedule_id: str) -> bool:
        async with self._sessions.begin() as session:
            result = await session.execute(delete(ScheduleRow).where(ScheduleRow.id == schedule_id))
            return result.rowcount > 0

    async def fire_due(self, now: datetime, limit: int, planner: Planner) -> tuple[int, list[Job]]:
        """Returns how many schedules were handled, and the jobs created."""
        statement = (
            select(ScheduleRow)
            .where(ScheduleRow.enabled, ScheduleRow.next_run_at <= now)
            .order_by(ScheduleRow.next_run_at).limit(limit).with_for_update(skip_locked=True)
        )
        async with self._sessions.begin() as session:
            due = [_schedule(row) for row in await session.scalars(statement)]
            if not due:
                return 0, []
            owners = await session.scalars(
                select(UserRow).where(UserRow.id.in_({s.owner_id for s in due if s.owner_id}), ~UserRow.disabled)
            )
            # "user" is what every account may do (an admin's stored roles may not repeat it).
            roles = {u.id: frozenset({"user", *(r.role for r in u.roles)}) for u in owners}
            active = set(await session.scalars(
                select(JobRow.schedule_id).distinct()
                .where(JobRow.schedule_id.in_([s.id for s in due]), JobRow.status.in_(_ACTIVE))
            ))
            created: list[Job] = []
            for schedule in due:
                plan = _plan(planner, schedule, roles.get(schedule.owner_id), schedule.id in active)
                created += plan.jobs
                await session.execute(
                    update(ScheduleRow).where(ScheduleRow.id == schedule.id).values(**plan.changes, updated_at=now)
                    .execution_options(synchronize_session=False)
                )
            if created:
                await session.execute(insert(JobRow), [job_values(job) for job in created])
            return len(due), created
