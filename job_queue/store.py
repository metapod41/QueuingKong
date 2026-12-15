"""Persistent job records (PostgreSQL in production; in memory for development and tests).

Every status change is a compare-and-set: ``UPDATE jobs SET status = :new ...
WHERE id = :id AND status IN (:allowed) RETURNING *``. If another process has
already moved the job on (finished it, say), the update matches no row and the
caller learns that from the ``None`` result, instead of overwriting newer
state. That's what makes duplicate deliveries harmless to the record.

Job ids are UUIDv7 (time-ordered), so "newest first" and keyset pagination
order by id alone.
"""

from collections import Counter
from collections.abc import Awaitable, Callable, Collection
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Protocol
from uuid import UUID

from pydantic import BaseModel
from sqlalchemy import and_, case, func, insert, not_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from database.models import JobFailureRow, JobRow
from job_queue.jobs import ALLOWED_SOURCES, Job, JobError, JobFailure, JobStatus

# Queues a due job. False: it can't be queued now and stays scheduled.
Publish = Callable[[Job], Awaitable[bool]]
Lane = tuple[str, str]  # queue, priority


@dataclass(frozen=True, slots=True)
class JobQuery:
    status: JobStatus | None = None
    task: str | None = None
    queue: str | None = None
    submitted_by: UUID | None = None
    dead_lettered: bool = False  # only jobs in the dead-letter queue
    error_type: str | None = None
    schedule_id: str | None = None
    before_id: str | None = None  # keyset cursor: ids are time-ordered
    limit: int = 50


class JobPage(BaseModel):
    items: list[Any]  # JobView in the API layer; Job here
    next_before_id: str | None


class TaskCounts(BaseModel):
    task: str
    scheduled: int = 0
    pending: int = 0
    running: int = 0
    retrying: int = 0
    completed: int = 0
    failed: int = 0
    cancelled: int = 0


class Backlog(BaseModel):
    """Jobs waiting for their time, and how far behind the schedulers are."""

    scheduled: int
    overdue: int  # their time has come but no scheduler has queued them yet
    oldest_overdue_seconds: float | None


class JobStats(BaseModel):
    by_status: dict[str, int]
    by_task: list[TaskCounts]


class DeadLetterGroup(BaseModel):
    task: str
    error_type: str | None
    count: int
    oldest: datetime
    newest: datetime


class JobStore(Protocol):
    async def create(self, job: Job) -> Job: ...
    async def get(self, job_id: str) -> Job | None: ...
    async def mark_running(self, job_id: str, worker: str, at: datetime) -> Job | None: ...
    async def mark_completed(self, job_id: str, result: Any, at: datetime) -> Job | None: ...
    async def mark_retrying(self, job_id: str, error: JobError, at: datetime, retry_at: datetime) -> Job | None: ...
    async def mark_failed(
        self, job_id: str, error: JobError, at: datetime, *, dead_letter: bool = False
    ) -> Job | None: ...
    async def failures(self, job_id: str) -> list[JobFailure]: ...
    async def requeue(self, job_id: str, payload: dict[str, Any], max_attempts: int, at: datetime) -> Job | None: ...
    async def discard(self, job_id: str, at: datetime) -> Job | None: ...
    async def dead_letter_groups(self) -> list[DeadLetterGroup]: ...
    async def request_cancel(self, job_id: str, at: datetime) -> Job | None: ...
    async def mark_cancelled(self, job_id: str, at: datetime) -> Job | None: ...
    async def cancel_requested(self, job_ids: Collection[str]) -> set[str]: ...
    async def promote_scheduled(
        self, now: datetime, limit: int, publish: Publish, blocked: Collection[Lane] = ()
    ) -> list[Job]: ...
    async def backlog(self, now: datetime) -> Backlog: ...
    async def query(self, q: JobQuery) -> tuple[list[Job], str | None]: ...
    async def stats(self, *, submitted_by: UUID | None = None) -> JobStats: ...


def _stats(rows: list[tuple[str, str, int]]) -> JobStats:
    by_status = {status.value: 0 for status in JobStatus}
    by_task: dict[str, TaskCounts] = {}
    for task, status, count in rows:
        by_status[status] += count
        counts = by_task.setdefault(task, TaskCounts(task=task))
        setattr(counts, status, getattr(counts, status) + count)
    return JobStats(by_status=by_status, by_task=sorted(by_task.values(), key=lambda c: c.task))


def _failure(job: Job, error: JobError, at: datetime, retry_at: datetime | None) -> JobFailure:
    return JobFailure(
        attempt=job.attempts, round=job.requeues, worker=job.worker, kind=error.kind, type=error.type,
        message=error.message, traceback=error.traceback, occurred_at=at, retry_at=retry_at,
    )


def _sorted_groups(groups: list[DeadLetterGroup]) -> list[DeadLetterGroup]:
    return sorted(groups, key=lambda g: (-g.count, g.task, g.error_type or ""))


def _backlog(scheduled: int, overdue: int, oldest: datetime | None, now: datetime) -> Backlog:
    late = round((now - oldest).total_seconds(), 3) if overdue and oldest else None
    return Backlog(scheduled=scheduled, overdue=overdue, oldest_overdue_seconds=late)


# A requeued job starts over with a full attempt budget; job_failures keeps the history.
_FRESH: dict[str, Any] = {
    "attempts": 0, "failures": 0, "worker": None, "started_at": None, "finished_at": None, "error": None,
    "result": None, "next_attempt_at": None, "dead_lettered_at": None, "cancel_requested_at": None,
}

_WAITING = (JobStatus.SCHEDULED, JobStatus.PENDING, JobStatus.RETRYING)


# --- In memory ------------------------------------------------------------------------------


class InMemoryJobStore:
    """Development and tests. Single process only: a separate worker can't see it."""

    def __init__(self) -> None:
        self._jobs: dict[str, Job] = {}
        self._failures: dict[str, list[JobFailure]] = {}

    async def create(self, job: Job) -> Job:
        if job.id in self._jobs:
            raise ValueError(f"job {job.id} already exists")
        job = job.evolve(updated_at=job.created_at)
        self._jobs[job.id] = job
        return job

    async def get(self, job_id: str) -> Job | None:
        return self._jobs.get(job_id)

    def _transition(self, job_id: str, to: JobStatus, at: datetime, **changes: Any) -> Job | None:
        # No await between the check and the write: atomic on one event loop.
        job = self._jobs.get(job_id)
        if job is None or job.status not in ALLOWED_SOURCES[to]:
            return None
        job = job.evolve(status=to, updated_at=at, **changes)
        self._jobs[job_id] = job
        return job

    async def mark_running(self, job_id: str, worker: str, at: datetime) -> Job | None:
        job = self._jobs.get(job_id)
        attempts = (job.attempts if job else 0) + 1
        return self._transition(
            job_id, JobStatus.RUNNING, at, worker=worker, started_at=at, finished_at=None, attempts=attempts,
            error=None, result=None, next_attempt_at=None,
        )

    async def mark_completed(self, job_id: str, result: Any, at: datetime) -> Job | None:
        return self._transition(job_id, JobStatus.COMPLETED, at, result=result, finished_at=at)

    def _fail(self, job_id: str, to: JobStatus, error: JobError, at: datetime, retry_at: datetime | None,
              **changes: Any) -> Job | None:
        current = self._jobs.get(job_id)
        job = self._transition(
            job_id, to, at, error=error.as_dict(), finished_at=at, next_attempt_at=retry_at,
            failures=(current.failures if current else 0) + 1, **changes,
        )
        if job is not None:
            self._failures.setdefault(job_id, []).append(_failure(job, error, at, retry_at))
        return job

    async def mark_retrying(self, job_id: str, error: JobError, at: datetime, retry_at: datetime) -> Job | None:
        job = self._jobs.get(job_id)
        if job is None or job.cancel_requested_at is not None:
            return None
        return self._fail(job_id, JobStatus.RETRYING, error, at, retry_at)

    async def mark_failed(
        self, job_id: str, error: JobError, at: datetime, *, dead_letter: bool = False
    ) -> Job | None:
        return self._fail(job_id, JobStatus.FAILED, error, at, None, dead_lettered_at=at if dead_letter else None)

    async def failures(self, job_id: str) -> list[JobFailure]:
        return list(self._failures.get(job_id, []))

    async def requeue(self, job_id: str, payload: dict[str, Any], max_attempts: int, at: datetime) -> Job | None:
        job = self._jobs.get(job_id)
        return self._transition(
            job_id, JobStatus.PENDING, at, payload=payload, max_attempts=max_attempts, **_FRESH,
            requeues=(job.requeues if job else 0) + 1,
        )

    async def discard(self, job_id: str, at: datetime) -> Job | None:
        job = self._jobs.get(job_id)
        if job is None or job.dead_lettered_at is None:
            return None
        self._jobs[job_id] = job = job.evolve(dead_lettered_at=None, updated_at=at)
        return job

    async def dead_letter_groups(self) -> list[DeadLetterGroup]:
        groups: dict[tuple[str, str], list[datetime]] = {}
        for job in self._jobs.values():
            if job.dead_lettered_at is not None:
                groups.setdefault((job.task, (job.error or {}).get("type")), []).append(job.dead_lettered_at)
        return _sorted_groups([
            DeadLetterGroup(task=task, error_type=error, count=len(times), oldest=min(times), newest=max(times))
            for (task, error), times in groups.items()
        ])

    async def request_cancel(self, job_id: str, at: datetime) -> Job | None:
        job = self._jobs.get(job_id)
        if job is None or job.status.terminal:
            return None
        changes: dict[str, Any] = {"cancel_requested_at": job.cancel_requested_at or at, "updated_at": at}
        if job.status in _WAITING:
            changes |= {"status": JobStatus.CANCELLED, "finished_at": at, "next_attempt_at": None}
        self._jobs[job_id] = job = job.evolve(**changes)
        return job

    async def mark_cancelled(self, job_id: str, at: datetime) -> Job | None:
        job = self._jobs.get(job_id)
        if job is None or job.cancel_requested_at is None:
            return None
        return self._transition(job_id, JobStatus.CANCELLED, at, finished_at=at, next_attempt_at=None)

    async def cancel_requested(self, job_ids: Collection[str]) -> set[str]:
        return {i for i in job_ids if i in self._jobs and self._jobs[i].cancel_requested_at is not None}

    async def promote_scheduled(
        self, now: datetime, limit: int, publish: Publish, blocked: Collection[Lane] = ()
    ) -> list[Job]:
        due = sorted(
            (j for j in self._jobs.values() if j.status is JobStatus.SCHEDULED and j.scheduled_for <= now
             and (j.queue, j.priority) not in blocked),
            key=lambda j: (j.scheduled_for, j.id),
        )
        promoted = []
        for job in due[:limit]:
            if await publish(job) and self._jobs[job.id].status is JobStatus.SCHEDULED:
                self._jobs[job.id] = job = job.evolve(status=JobStatus.PENDING, updated_at=now)
                promoted.append(job)
        return promoted

    async def backlog(self, now: datetime) -> Backlog:
        times = [j.scheduled_for for j in self._jobs.values() if j.status is JobStatus.SCHEDULED]
        return _backlog(len(times), sum(t <= now for t in times), min(times, default=None), now)

    async def query(self, q: JobQuery) -> tuple[list[Job], str | None]:
        jobs = sorted(self._jobs.values(), key=lambda j: j.id, reverse=True)
        matches = [
            j for j in jobs
            if (q.status is None or j.status == q.status)
            and (q.task is None or j.task == q.task)
            and (q.queue is None or j.queue == q.queue)
            and (q.submitted_by is None or j.submitted_by == q.submitted_by)
            and (not q.dead_lettered or j.dead_lettered_at is not None)
            and (q.schedule_id is None or j.schedule_id == q.schedule_id)
            and (q.error_type is None or (j.error or {}).get("type") == q.error_type)
            and (q.before_id is None or j.id < q.before_id)
        ]
        page = matches[: q.limit + 1]
        items = page[: q.limit]
        return items, (items[-1].id if len(page) > q.limit else None)

    def schedule_is_active(self, schedule_id: str) -> bool:
        return any(j.schedule_id == schedule_id and not j.status.terminal for j in self._jobs.values())

    def unlink_schedule(self, schedule_id: str) -> None:
        for job in [j for j in self._jobs.values() if j.schedule_id == schedule_id]:
            self._jobs[job.id] = job.evolve(schedule_id=None)

    async def stats(self, *, submitted_by: UUID | None = None) -> JobStats:
        counts = Counter(
            (j.task, j.status.value) for j in self._jobs.values()
            if submitted_by is None or j.submitted_by == submitted_by
        )
        return _stats([(task, status, n) for (task, status), n in counts.items()])


# --- SQL ------------------------------------------------------------------------------------


def job_values(job: Job) -> dict[str, Any]:
    """Column values of a new job."""
    return {
        "id": job.id, "task": job.task, "queue": job.queue, "priority": job.priority,
        "status": job.status.value, "payload": job.payload, "created_at": job.created_at,
        "updated_at": job.created_at, "submitted_by": job.submitted_by, "correlation_id": job.correlation_id,
        "attempts": job.attempts, "max_attempts": job.max_attempts, "scheduled_for": job.scheduled_for,
        "schedule_id": job.schedule_id,
    }


def _job(row: JobRow) -> Job:
    return Job(
        id=row.id, task=row.task, queue=row.queue, priority=row.priority, status=JobStatus(row.status),
        payload=row.payload or {}, created_at=row.created_at, submitted_by=row.submitted_by,
        correlation_id=row.correlation_id, attempts=row.attempts, worker=row.worker, started_at=row.started_at,
        finished_at=row.finished_at, result=row.result, error=row.error, updated_at=row.updated_at,
        failures=row.failures, max_attempts=row.max_attempts, next_attempt_at=row.next_attempt_at,
        dead_lettered_at=row.dead_lettered_at, requeues=row.requeues, scheduled_for=row.scheduled_for,
        schedule_id=row.schedule_id, cancel_requested_at=row.cancel_requested_at,
    )


class SqlJobStore:
    def __init__(self, sessions: async_sessionmaker[AsyncSession]) -> None:
        self._sessions = sessions

    async def create(self, job: Job) -> Job:
        async with self._sessions.begin() as session:
            await session.execute(insert(JobRow).values(**job_values(job)))
        return job.evolve(updated_at=job.created_at)

    async def get(self, job_id: str) -> Job | None:
        async with self._sessions() as session:
            row = await session.get(JobRow, job_id)
            return _job(row) if row else None

    async def _transition(
        self, job_id: str, to: JobStatus, at: datetime, *,
        failure: tuple[JobError, datetime | None] | None = None, where: Collection[Any] = (), **values: Any,
    ) -> Job | None:
        sources = [s.value for s in ALLOWED_SOURCES[to]]
        statement = (
            update(JobRow)
            .where(JobRow.id == job_id, JobRow.status.in_(sources), *where)
            .values(status=to.value, updated_at=at, **values)
            .returning(JobRow)
        )
        async with self._sessions.begin() as session:
            row = (await session.execute(statement)).scalar_one_or_none()
            job = _job(row) if row else None
            if job is not None and failure is not None:
                # Same transaction: the history can't disagree with the status.
                record = _failure(job, failure[0], at, failure[1])
                await session.execute(insert(JobFailureRow).values(job_id=job_id, **record.model_dump()))
            return job

    async def mark_running(self, job_id: str, worker: str, at: datetime) -> Job | None:
        return await self._transition(
            job_id, JobStatus.RUNNING, at, worker=worker, started_at=at, finished_at=None,
            attempts=JobRow.attempts + 1, error=None, result=None, next_attempt_at=None,
        )

    async def mark_completed(self, job_id: str, result: Any, at: datetime) -> Job | None:
        return await self._transition(job_id, JobStatus.COMPLETED, at, result=result, finished_at=at)

    async def mark_retrying(self, job_id: str, error: JobError, at: datetime, retry_at: datetime) -> Job | None:
        return await self._transition(
            job_id, JobStatus.RETRYING, at, failure=(error, retry_at),
            where=[JobRow.cancel_requested_at.is_(None)],  # asked to stop: don't start another attempt
            error=error.as_dict(), finished_at=at,
            next_attempt_at=retry_at, failures=JobRow.failures + 1,
        )

    async def mark_failed(
        self, job_id: str, error: JobError, at: datetime, *, dead_letter: bool = False
    ) -> Job | None:
        # Dead-lettering is part of the same UPDATE that records the final
        # failure: there is no second system to keep in step with it.
        return await self._transition(
            job_id, JobStatus.FAILED, at, failure=(error, None), error=error.as_dict(), finished_at=at,
            next_attempt_at=None, failures=JobRow.failures + 1, dead_lettered_at=at if dead_letter else None,
        )

    async def failures(self, job_id: str) -> list[JobFailure]:
        async with self._sessions() as session:
            rows = await session.scalars(
                select(JobFailureRow).where(JobFailureRow.job_id == job_id).order_by(JobFailureRow.id)
            )
            return [JobFailure.model_validate(row, from_attributes=True) for row in rows]

    async def requeue(self, job_id: str, payload: dict[str, Any], max_attempts: int, at: datetime) -> Job | None:
        return await self._transition(
            job_id, JobStatus.PENDING, at, payload=payload, max_attempts=max_attempts, **_FRESH,
            requeues=JobRow.requeues + 1,
        )

    async def discard(self, job_id: str, at: datetime) -> Job | None:
        statement = (
            update(JobRow).where(JobRow.id == job_id, JobRow.dead_lettered_at.is_not(None))
            .values(dead_lettered_at=None, updated_at=at).returning(JobRow)
        )
        async with self._sessions.begin() as session:
            row = (await session.execute(statement)).scalar_one_or_none()
            return _job(row) if row else None

    async def dead_letter_groups(self) -> list[DeadLetterGroup]:
        error_type = JobRow.error["type"].as_string().label("error_type")
        dead = (
            select(JobRow.task, error_type, JobRow.dead_lettered_at)
            .where(JobRow.dead_lettered_at.is_not(None)).subquery()
        )
        at = dead.c.dead_lettered_at
        statement = (
            select(dead.c.task, dead.c.error_type, func.count(), func.min(at), func.max(at))
            .group_by(dead.c.task, dead.c.error_type)
        )
        async with self._sessions() as session:
            rows = (await session.execute(statement)).all()
        return _sorted_groups([
            DeadLetterGroup(task=t, error_type=e, count=n, oldest=oldest, newest=newest)
            for t, e, n, oldest, newest in rows
        ])

    # --- Cancellation and scheduling (Brick 14) ---------------------------------------------

    async def request_cancel(self, job_id: str, at: datetime) -> Job | None:
        """Cancel a waiting job, or ask for a running one to be stopped. None if it already ended.

        One UPDATE that decides by the row's current status, so it can't race
        with a worker picking the job up at the same moment.
        """
        waiting = JobRow.status.in_([s.value for s in _WAITING])
        statement = (
            update(JobRow).where(JobRow.id == job_id, waiting | (JobRow.status == JobStatus.RUNNING.value))
            .values(
                status=case((waiting, JobStatus.CANCELLED.value), else_=JobRow.status),
                finished_at=case((waiting, at), else_=JobRow.finished_at),
                cancel_requested_at=func.coalesce(JobRow.cancel_requested_at, at),
                next_attempt_at=None, updated_at=at,
            ).returning(JobRow)
        )
        async with self._sessions.begin() as session:
            row = (await session.execute(statement)).scalar_one_or_none()
            return _job(row) if row else None

    async def mark_cancelled(self, job_id: str, at: datetime) -> Job | None:
        return await self._transition(
            job_id, JobStatus.CANCELLED, at, where=[JobRow.cancel_requested_at.is_not(None)],
            finished_at=at, next_attempt_at=None,
        )

    async def cancel_requested(self, job_ids: Collection[str]) -> set[str]:
        async with self._sessions() as session:
            return set(await session.scalars(
                select(JobRow.id).where(JobRow.id.in_(list(job_ids)), JobRow.cancel_requested_at.is_not(None))
            ))

    async def promote_scheduled(
        self, now: datetime, limit: int, publish: Publish, blocked: Collection[Lane] = ()
    ) -> list[Job]:
        """Queue due jobs: lock them, ``publish`` each, mark the published ones PENDING.

        ``SKIP LOCKED`` lets several schedulers work at once on different jobs.
        If anything fails before the commit, the jobs are still SCHEDULED and
        are published again later; ``publish`` must therefore be idempotent.
        """
        statement = (
            select(JobRow)
            .where(
                JobRow.status == JobStatus.SCHEDULED.value, JobRow.scheduled_for <= now,
                *(not_(and_(JobRow.queue == queue, JobRow.priority == priority)) for queue, priority in blocked),
            )
            .order_by(JobRow.scheduled_for, JobRow.id).limit(limit).with_for_update(skip_locked=True)
        )
        async with self._sessions.begin() as session:
            due = [_job(row) for row in await session.scalars(statement)]
            promoted = [job for job in due if await publish(job)]
            if promoted:
                await session.execute(
                    update(JobRow).where(JobRow.id.in_([j.id for j in promoted]))
                    .values(status=JobStatus.PENDING.value, updated_at=now)
                    .execution_options(synchronize_session=False)
                )
        return [job.evolve(status=JobStatus.PENDING, updated_at=now) for job in promoted]

    async def backlog(self, now: datetime) -> Backlog:
        at = JobRow.scheduled_for
        statement = (
            select(func.count(), func.count(case((at <= now, 1))), func.min(at))
            .where(JobRow.status == JobStatus.SCHEDULED.value)
        )
        async with self._sessions() as session:
            return _backlog(*(await session.execute(statement)).one(), now)

    async def query(self, q: JobQuery) -> tuple[list[Job], str | None]:
        conditions = []
        if q.status is not None:
            conditions.append(JobRow.status == q.status.value)
        if q.task is not None:
            conditions.append(JobRow.task == q.task)
        if q.schedule_id is not None:
            conditions.append(JobRow.schedule_id == q.schedule_id)
        if q.queue is not None:
            conditions.append(JobRow.queue == q.queue)
        if q.submitted_by is not None:
            conditions.append(JobRow.submitted_by == q.submitted_by)
        if q.dead_lettered:
            conditions.append(JobRow.dead_lettered_at.is_not(None))
        if q.error_type is not None:
            conditions.append(JobRow.error["type"].as_string() == q.error_type)
        if q.before_id is not None:
            conditions.append(JobRow.id < q.before_id)
        async with self._sessions() as session:
            rows = list(await session.scalars(
                select(JobRow).where(*conditions).order_by(JobRow.id.desc()).limit(q.limit + 1)
            ))
        items = [_job(r) for r in rows[: q.limit]]
        return items, (items[-1].id if len(rows) > q.limit else None)

    async def stats(self, *, submitted_by: UUID | None = None) -> JobStats:
        statement = select(JobRow.task, JobRow.status, func.count()).group_by(JobRow.task, JobRow.status)
        if submitted_by is not None:
            statement = statement.where(JobRow.submitted_by == submitted_by)
        async with self._sessions() as session:
            rows = list((await session.execute(statement)).all())
        return _stats([(task, status, n) for task, status, n in rows])


def utc_now() -> datetime:
    return datetime.now(UTC)
