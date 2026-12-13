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
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Protocol
from uuid import UUID

from pydantic import BaseModel
from sqlalchemy import func, insert, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from database.models import JobRow
from job_queue.jobs import ALLOWED_SOURCES, Job, JobError, JobStatus


@dataclass(frozen=True, slots=True)
class JobQuery:
    status: JobStatus | None = None
    task: str | None = None
    queue: str | None = None
    submitted_by: UUID | None = None
    before_id: str | None = None  # keyset cursor: ids are time-ordered
    limit: int = 50


class JobPage(BaseModel):
    items: list[Any]  # JobView in the API layer; Job here
    next_before_id: str | None


class TaskCounts(BaseModel):
    task: str
    pending: int = 0
    running: int = 0
    completed: int = 0
    failed: int = 0


class JobStats(BaseModel):
    by_status: dict[str, int]
    by_task: list[TaskCounts]


class JobStore(Protocol):
    async def create(self, job: Job) -> Job: ...
    async def get(self, job_id: str) -> Job | None: ...
    async def mark_running(self, job_id: str, worker: str, at: datetime) -> Job | None: ...
    async def mark_completed(self, job_id: str, result: Any, at: datetime) -> Job | None: ...
    async def mark_failed(self, job_id: str, error: JobError, at: datetime) -> Job | None: ...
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


# --- In memory ------------------------------------------------------------------------------


class InMemoryJobStore:
    """Development and tests. Single process only: a separate worker can't see it."""

    def __init__(self) -> None:
        self._jobs: dict[str, Job] = {}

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
            error=None, result=None,
        )

    async def mark_completed(self, job_id: str, result: Any, at: datetime) -> Job | None:
        return self._transition(job_id, JobStatus.COMPLETED, at, result=result, finished_at=at)

    async def mark_failed(self, job_id: str, error: JobError, at: datetime) -> Job | None:
        return self._transition(job_id, JobStatus.FAILED, at, error=error.as_dict(), finished_at=at)

    async def query(self, q: JobQuery) -> tuple[list[Job], str | None]:
        jobs = sorted(self._jobs.values(), key=lambda j: j.id, reverse=True)
        matches = [
            j for j in jobs
            if (q.status is None or j.status == q.status)
            and (q.task is None or j.task == q.task)
            and (q.queue is None or j.queue == q.queue)
            and (q.submitted_by is None or j.submitted_by == q.submitted_by)
            and (q.before_id is None or j.id < q.before_id)
        ]
        page = matches[: q.limit + 1]
        items = page[: q.limit]
        return items, (items[-1].id if len(page) > q.limit else None)

    async def stats(self, *, submitted_by: UUID | None = None) -> JobStats:
        counts = Counter(
            (j.task, j.status.value) for j in self._jobs.values()
            if submitted_by is None or j.submitted_by == submitted_by
        )
        return _stats([(task, status, n) for (task, status), n in counts.items()])


# --- SQL ------------------------------------------------------------------------------------


def _job(row: JobRow) -> Job:
    return Job(
        id=row.id, task=row.task, queue=row.queue, priority=row.priority, status=JobStatus(row.status),
        payload=row.payload or {}, created_at=row.created_at, submitted_by=row.submitted_by,
        correlation_id=row.correlation_id, attempts=row.attempts, worker=row.worker, started_at=row.started_at,
        finished_at=row.finished_at, result=row.result, error=row.error, updated_at=row.updated_at,
    )


class SqlJobStore:
    def __init__(self, sessions: async_sessionmaker[AsyncSession]) -> None:
        self._sessions = sessions

    async def create(self, job: Job) -> Job:
        values = {
            "id": job.id, "task": job.task, "queue": job.queue, "priority": job.priority,
            "status": job.status.value, "payload": job.payload, "created_at": job.created_at,
            "updated_at": job.created_at, "submitted_by": job.submitted_by, "correlation_id": job.correlation_id,
            "attempts": job.attempts,
        }
        async with self._sessions.begin() as session:
            await session.execute(insert(JobRow).values(**values))
        return job.evolve(updated_at=job.created_at)

    async def get(self, job_id: str) -> Job | None:
        async with self._sessions() as session:
            row = await session.get(JobRow, job_id)
            return _job(row) if row else None

    async def _transition(self, job_id: str, to: JobStatus, at: datetime, **values: Any) -> Job | None:
        sources = [s.value for s in ALLOWED_SOURCES[to]]
        statement = (
            update(JobRow)
            .where(JobRow.id == job_id, JobRow.status.in_(sources))
            .values(status=to.value, updated_at=at, **values)
            .returning(JobRow)
        )
        async with self._sessions.begin() as session:
            row = (await session.execute(statement)).scalar_one_or_none()
            return _job(row) if row else None

    async def mark_running(self, job_id: str, worker: str, at: datetime) -> Job | None:
        return await self._transition(
            job_id, JobStatus.RUNNING, at, worker=worker, started_at=at, finished_at=None,
            attempts=JobRow.attempts + 1, error=None, result=None,
        )

    async def mark_completed(self, job_id: str, result: Any, at: datetime) -> Job | None:
        return await self._transition(job_id, JobStatus.COMPLETED, at, result=result, finished_at=at)

    async def mark_failed(self, job_id: str, error: JobError, at: datetime) -> Job | None:
        return await self._transition(job_id, JobStatus.FAILED, at, error=error.as_dict(), finished_at=at)

    async def query(self, q: JobQuery) -> tuple[list[Job], str | None]:
        conditions = []
        if q.status is not None:
            conditions.append(JobRow.status == q.status.value)
        if q.task is not None:
            conditions.append(JobRow.task == q.task)
        if q.queue is not None:
            conditions.append(JobRow.queue == q.queue)
        if q.submitted_by is not None:
            conditions.append(JobRow.submitted_by == q.submitted_by)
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
