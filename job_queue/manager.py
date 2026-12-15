"""The queue manager: the job engine's front door.

Submitting a job:

1. Look the task up in the registry and check the caller may run it.
2. Validate the payload against the task's Pydantic model (422 on failure).
3. Choose the queue and priority (the task's defaults; the caller may pick a
   priority) - priority-based queue selection: the priority decides which
   lane of the queue the message goes to.
4. **Insert the job row (PENDING) in PostgreSQL**, then
5. **publish the message** to Redis.

Two writes to two systems can't be atomic (the dual-write problem). The order
is chosen so the failure modes are visible and safe:

* Row written, publish fails (Redis down, queue full): the row is marked
  FAILED with ``enqueue_failed`` and the caller gets 503. Nothing silently
  disappears.
* Process dies between the two writes: a PENDING row with no message. It is
  visible (``status=pending`` and old) but never runs. A transactional outbox,
  or a reconciler that re-publishes stale PENDING jobs, closes this gap
  (Brick 15).
* Jobs for later (``run_at``) are only written to PostgreSQL. A scheduler process
  queues them when their time comes (``scheduler.py``), so accepting them
  doesn't need Redis at all.
* The reverse order (publish first) would let a worker pick up a job whose
  row doesn't exist yet.
"""

import logging
from collections.abc import Iterable
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

from redis.exceptions import RedisError

from core.request_context import current_correlation_id
from job_queue.broker import QueueFull, StreamBroker
from job_queue.ids import new_job_id
from job_queue.jobs import Job, JobError, JobFailure, JobStatus
from job_queue.messages import Message, MessageTooLarge, Priority, encode
from job_queue.registry import TaskDefinition, TaskRegistry
from job_queue.store import JobQuery, JobStats, JobStore

logger = logging.getLogger(__name__)


class TaskNotAllowed(PermissionError):
    def __init__(self, task: str) -> None:
        super().__init__(f"you may not submit task '{task}'")
        self.task = task


class QueueNotConfigured(LookupError):
    pass


class NotRequeueable(Exception):
    """Only failed jobs can be requeued."""

    def __init__(self, job: Job) -> None:
        super().__init__(f"job {job.id} is {job.status.value}; only failed jobs can be requeued")
        self.job = job


class InvalidRunTime(ValueError):
    pass


class NotCancellable(Exception):
    """The job already ended."""

    def __init__(self, job: Job) -> None:
        super().__init__(f"job {job.id} is already {job.status.value}")
        self.job = job


class EnqueueFailed(Exception):
    """The job was recorded but couldn't be queued; it has been marked failed."""

    def __init__(self, job: Job, cause: Exception) -> None:
        super().__init__(f"job {job.id} could not be queued: {type(cause).__name__}")
        self.job = job
        self.cause = cause


class QueueManager:
    def __init__(self, broker: StreamBroker, store: JobStore, registry: TaskRegistry) -> None:
        self.broker = broker
        self.store = store
        self.registry = registry

    @property
    def queues(self) -> list[str]:
        return list(self.broker.settings.queues)

    async def submit(
        self,
        task_name: str,
        payload: dict[str, Any] | None = None,
        *,
        priority: Priority | None = None,
        submitted_by: UUID | None = None,
        caller_roles: Iterable[str] | None = None,
        correlation_id: str | None = None,
        run_at: datetime | None = None,
    ) -> Job:
        """Validate, record and enqueue a job, or record it for ``run_at``.

        Raises UnknownTaskError, InvalidRunTime, TaskNotAllowed, pydantic.ValidationError,
        QueueNotConfigured, MessageTooLarge, or EnqueueFailed.
        ``caller_roles=None`` skips the role check (trusted callers such as the CLI).
        """
        task, normalized = self.check(task_name, payload, caller_roles)
        now = datetime.now(UTC)
        later = run_at is not None and self._check_run_time(run_at, now)
        job = Job(
            id=new_job_id(), task=task.name, queue=task.queue, priority=priority or task.priority,
            status=JobStatus.SCHEDULED if later else JobStatus.PENDING, payload=normalized, created_at=now,
            scheduled_for=run_at,
            submitted_by=submitted_by, correlation_id=correlation_id or current_correlation_id(),
            max_attempts=task.retry_policy(self.broker.settings).max_attempts,
        )
        message = self.message(job)  # raises MessageTooLarge before anything is written
        job = await self.store.create(job)
        if later:
            logger.info("Scheduled job %s (%s) for %s", job.id, job.task, run_at.isoformat())
            return job
        await self._publish(job, message, dead_letter=False)
        logger.info("Queued job %s (%s) on %s/%s", job.id, job.task, job.queue, job.priority)
        return job

    def check(
        self, task_name: str, payload: dict[str, Any] | None, caller_roles: Iterable[str] | None
    ) -> tuple[TaskDefinition, dict[str, Any]]:
        """The task and the normalised payload, if this caller may submit it."""
        task = self.registry.get(task_name)
        if task.roles and caller_roles is not None and not task.roles & set(caller_roles):
            raise TaskNotAllowed(task_name)
        if task.queue not in self.broker.settings.queues:
            raise QueueNotConfigured(f"task '{task_name}' uses queue '{task.queue}', which is not configured")
        return task, task.validate_payload(payload or {}).model_dump(mode="json")

    def _check_run_time(self, run_at: datetime, now: datetime) -> bool:
        """Whether the job has to wait. A time clearly in the past is refused: it is
        usually a time zone mistake, and running at once would hide it."""
        if run_at < now - timedelta(seconds=60):
            raise InvalidRunTime("run_at is in the past")
        limit = self.broker.settings.schedule_max_ahead_days
        if run_at > now + timedelta(days=limit):
            raise InvalidRunTime(f"run_at is more than {limit} days ahead")
        return run_at > now

    def message(self, job: Job) -> Message:
        message = Message.new(
            job.task, job.payload, queue=job.queue, priority=job.priority, message_id=job.id,
            correlation_id=job.correlation_id, submitted_by=str(job.submitted_by) if job.submitted_by else None,
        )
        # A few bytes are reserved for the retry counter, so a retried message
        # can never outgrow the limit.
        encode(message, self.broker.settings.max_message_bytes - 8)
        return message

    async def _publish(self, job: Job, message: Message, *, dead_letter: bool) -> None:
        try:
            await self.broker.publish(message)
        except (QueueFull, RedisError, OSError) as exc:
            failed = await self.store.mark_failed(
                job.id, JobError("enqueue_failed", f"could not be queued: {type(exc).__name__}", kind="transient"),
                datetime.now(UTC), dead_letter=dead_letter,
            )
            logger.warning("Job %s (%s) could not be queued: %s", job.id, job.task, type(exc).__name__)
            raise EnqueueFailed(failed or job, exc) from exc

    # --- Recovering failed jobs (Brick 13) ------------------------------------------------

    async def requeue(self, job_id: str, payload: dict[str, Any] | None = None) -> Job | None:
        """Give a failed job a fresh set of attempts, optionally with a corrected payload.

        None if there is no such job. Raises NotRequeueable, UnknownTaskError,
        ValidationError or MessageTooLarge (nothing changed), or EnqueueFailed
        (the job is back in the dead-letter queue).
        """
        job = await self.store.get(job_id)
        if job is None:
            return None
        if job.status is not JobStatus.FAILED:
            raise NotRequeueable(job)
        task = self.registry.get(job.task)
        normalized = task.validate_payload(job.payload if payload is None else payload).model_dump(mode="json")
        message = self.message(job.evolve(payload=normalized))
        attempts = task.retry_policy(self.broker.settings).max_attempts
        requeued = await self.store.requeue(job_id, normalized, attempts, datetime.now(UTC))
        if requeued is None:  # someone else requeued it a moment ago
            raise NotRequeueable(await self.store.get(job_id) or job)
        await self._publish(requeued, message, dead_letter=True)
        logger.info("Requeued job %s (%s), recovery %d", job.id, job.task, requeued.requeues)
        return requeued

    async def discard(self, job_id: str) -> Job | None:
        """Take a job out of the dead-letter queue without running it (it stays FAILED)."""
        return await self.store.discard(job_id, datetime.now(UTC))

    async def cancel(self, job_id: str) -> Job | None:
        """Cancel a waiting job at once; ask a running one to stop. None if there is no such job.

        The returned job is CANCELLED, or still RUNNING with
        ``cancel_requested_at`` set. Cancelling twice is fine. Raises
        NotCancellable if it completed or failed.
        """
        job = await self.store.request_cancel(job_id, datetime.now(UTC))
        if job is None:
            job = await self.store.get(job_id)
            if job is not None and job.status is not JobStatus.CANCELLED:
                raise NotCancellable(job)
        return job

    async def failures(self, job_id: str) -> list[JobFailure]:
        return await self.store.failures(job_id)

    async def get(self, job_id: str) -> Job | None:
        return await self.store.get(job_id)

    async def list(self, query: JobQuery) -> tuple[list[Job], str | None]:
        return await self.store.query(query)

    async def stats(self, *, submitted_by: UUID | None = None) -> JobStats:
        return await self.store.stats(submitted_by=submitted_by)


__all__ = ["EnqueueFailed", "InvalidRunTime", "MessageTooLarge", "NotCancellable", "QueueManager", "QueueNotConfigured", "TaskNotAllowed"]
