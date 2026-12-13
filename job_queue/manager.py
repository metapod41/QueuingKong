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
* The reverse order (publish first) would let a worker pick up a job whose
  row doesn't exist yet.
"""

import logging
from collections.abc import Iterable
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from redis.exceptions import RedisError

from core.request_context import current_correlation_id
from job_queue.broker import QueueFull, StreamBroker
from job_queue.ids import new_job_id
from job_queue.jobs import Job, JobError, JobStatus
from job_queue.messages import Message, MessageTooLarge, Priority, encode
from job_queue.registry import TaskRegistry
from job_queue.store import JobQuery, JobStats, JobStore

logger = logging.getLogger(__name__)


class TaskNotAllowed(PermissionError):
    def __init__(self, task: str) -> None:
        super().__init__(f"you may not submit task '{task}'")
        self.task = task


class QueueNotConfigured(LookupError):
    pass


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
    ) -> Job:
        """Validate, record and enqueue a job.

        Raises UnknownTaskError, TaskNotAllowed, pydantic.ValidationError,
        QueueNotConfigured, MessageTooLarge, or EnqueueFailed.
        ``caller_roles=None`` skips the role check (trusted callers such as the CLI).
        """
        task = self.registry.get(task_name)
        if task.roles and caller_roles is not None and not task.roles & set(caller_roles):
            raise TaskNotAllowed(task_name)
        if task.queue not in self.broker.settings.queues:
            raise QueueNotConfigured(f"task '{task_name}' uses queue '{task.queue}', which is not configured")
        normalized = task.validate_payload(payload or {}).model_dump(mode="json")
        job = Job(
            id=new_job_id(), task=task.name, queue=task.queue, priority=priority or task.priority,
            status=JobStatus.PENDING, payload=normalized, created_at=datetime.now(UTC),
            submitted_by=submitted_by, correlation_id=correlation_id or current_correlation_id(),
        )
        message = Message.new(
            job.task, job.payload, queue=job.queue, priority=job.priority, message_id=job.id,
            correlation_id=job.correlation_id, submitted_by=str(submitted_by) if submitted_by else None,
        )
        # Check the size before writing anything, so an oversized job leaves no row behind.
        encode(message, self.broker.settings.max_message_bytes)  # raises MessageTooLarge

        job = await self.store.create(job)
        try:
            await self.broker.publish(message)
        except (QueueFull, RedisError, OSError) as exc:
            failed = await self.store.mark_failed(
                job.id, JobError("enqueue_failed", f"could not be queued: {type(exc).__name__}"),
                datetime.now(UTC),
            )
            logger.warning("Job %s (%s) could not be queued: %s", job.id, job.task, type(exc).__name__)
            raise EnqueueFailed(failed or job, exc) from exc
        logger.info("Queued job %s (%s) on %s/%s", job.id, job.task, job.queue, job.priority)
        return job

    async def get(self, job_id: str) -> Job | None:
        return await self.store.get(job_id)

    async def list(self, query: JobQuery) -> tuple[list[Job], str | None]:
        return await self.store.query(query)

    async def stats(self, *, submitted_by: UUID | None = None) -> JobStats:
        return await self.store.stats(submitted_by=submitted_by)


__all__ = ["EnqueueFailed", "MessageTooLarge", "QueueManager", "QueueNotConfigured", "TaskNotAllowed"]
