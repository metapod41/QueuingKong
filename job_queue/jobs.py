"""Jobs: one submitted execution of a registered task, and its lifecycle.

::

    PENDING --(worker picks it up)--> RUNNING --(task returns)--> COMPLETED
    RUNNING --(transient failure, attempts left)--> RETRYING --(delay over)--> RUNNING
    RUNNING --(permanent failure, or attempts used up)--> FAILED (dead-lettered)
    RUNNING --(worker died; message redelivered)--> RUNNING (attempt + 1)
    PENDING --(could not be enqueued, or not runnable)--> FAILED
    FAILED --(an administrator requeues it)--> PENDING

COMPLETED is final; FAILED only changes through a manual requeue. The job row
in PostgreSQL is the source of truth for status; the Redis message only says
"this job should run". Every transition is a conditional update ("... WHERE
status IN (allowed sources)"), so two processes can't both move a job
forward, and a message delivered again after the job finished is recognised
and skipped. Cancellation is Brick 14.
"""

from dataclasses import dataclass, field, replace
from datetime import datetime
from enum import StrEnum
from typing import Any
from uuid import UUID

from pydantic import BaseModel

from job_queue.messages import Priority
from job_queue.retry import FailureKind


class JobStatus(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    RETRYING = "retrying"  # failed, waiting for its next attempt
    COMPLETED = "completed"
    FAILED = "failed"

    @property
    def terminal(self) -> bool:
        return self in (JobStatus.COMPLETED, JobStatus.FAILED)


# Which states each state may be entered from.
ALLOWED_SOURCES: dict[JobStatus, frozenset[JobStatus]] = {
    JobStatus.PENDING: frozenset({JobStatus.FAILED}),  # manual requeue
    # RUNNING again: redelivery after a worker died.
    JobStatus.RUNNING: frozenset({JobStatus.PENDING, JobStatus.RUNNING, JobStatus.RETRYING}),
    JobStatus.RETRYING: frozenset({JobStatus.RUNNING}),
    JobStatus.COMPLETED: frozenset({JobStatus.RUNNING}),
    JobStatus.FAILED: frozenset({JobStatus.PENDING, JobStatus.RUNNING, JobStatus.RETRYING}),
}


@dataclass(frozen=True, slots=True)
class JobError:
    type: str  # e.g. ValueError, TimeoutError, unknown_task, enqueue_failed
    message: str
    traceback: str | None = None
    kind: FailureKind = "permanent"

    def as_dict(self) -> dict[str, Any]:
        return {"type": self.type, "message": self.message, "traceback": self.traceback, "kind": self.kind}


class JobFailure(BaseModel):
    """One failed attempt, kept after the job is retried or requeued."""

    attempt: int
    round: int  # 0 for the original run, +1 per manual requeue
    worker: str | None
    kind: str
    type: str
    message: str
    traceback: str | None
    occurred_at: datetime
    retry_at: datetime | None  # None: no automatic retry followed


@dataclass(frozen=True, slots=True)
class Job:
    id: str
    task: str
    queue: str
    priority: Priority
    status: JobStatus
    payload: dict[str, Any]
    created_at: datetime
    submitted_by: UUID | None = None
    correlation_id: str | None = None
    attempts: int = 0  # executions started (since the last requeue)
    failures: int = 0  # executions that failed (the rest were interrupted or succeeded)
    max_attempts: int = 1
    next_attempt_at: datetime | None = None  # while RETRYING
    dead_lettered_at: datetime | None = None  # set while in the dead-letter queue
    requeues: int = 0  # manual recoveries
    worker: str | None = None  # consumer name of the last worker to run it
    started_at: datetime | None = None
    finished_at: datetime | None = None
    result: Any = None
    error: dict[str, Any] | None = None
    updated_at: datetime | None = field(default=None)

    def evolve(self, **changes: Any) -> "Job":
        return replace(self, **changes)

    @property
    def duration_ms(self) -> int | None:
        if self.started_at is None or self.finished_at is None:
            return None
        return max(round((self.finished_at - self.started_at).total_seconds() * 1000), 0)


class JobView(BaseModel):
    """A job as the API returns it."""

    id: str
    task: str
    queue: str
    priority: str
    status: JobStatus
    payload: dict[str, Any]
    result: Any
    error: dict[str, Any] | None
    attempts: int
    failures: int
    max_attempts: int
    next_attempt_at: datetime | None
    dead_lettered_at: datetime | None
    requeues: int
    worker: str | None
    submitted_by: UUID | None
    correlation_id: str | None
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    duration_ms: int | None

    @classmethod
    def of(cls, job: Job) -> "JobView":
        return cls(
            id=job.id, task=job.task, queue=job.queue, priority=job.priority, status=job.status,
            payload=job.payload, result=job.result, error=job.error, attempts=job.attempts, worker=job.worker,
            failures=job.failures, max_attempts=job.max_attempts, next_attempt_at=job.next_attempt_at,
            dead_lettered_at=job.dead_lettered_at, requeues=job.requeues,
            submitted_by=job.submitted_by, correlation_id=job.correlation_id, created_at=job.created_at,
            started_at=job.started_at, finished_at=job.finished_at, duration_ms=job.duration_ms,
        )
