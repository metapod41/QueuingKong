"""Executes jobs: the bridge between queue messages, the task registry and job records.

For each message (one at a time, highest priority lane first):

1. Load the job row. No row: the message wasn't created by the job API (or
   the row was removed), so it is quarantined (``unknown_job``).
2. Already COMPLETED, FAILED or CANCELLED: a duplicate delivery (the worker finished it
   but crashed before acknowledging). Skip it: the job record makes the
   redelivery harmless *to the record*. Side effects of a task that ran
   twice are the task's business (idempotency, Brick 15). Cancelled jobs end
   here too: cancelling one that waits only changes its row.
3. Unknown task name, or a payload the task's model rejects: FAILED (these
   can never succeed, so running or retrying is pointless).
4. PENDING or RETRYING (or RUNNING after a worker died) -> RUNNING, attempts + 1.
   A job interrupted too many times is failed instead of run: it may be what
   kills the workers.
5. Call the task under a timeout. Return value -> COMPLETED with the result.
   Exception or timeout: classified by the task's retry policy
   (``retry.py``). Transient with attempts left -> RETRYING, and the message is
   replaced by a delayed copy; otherwise FAILED and dead-lettered. The error
   type, message and a truncated traceback are kept (credentials masked).
6. The message is acknowledged once the outcome is recorded. If recording
   fails (database down), the message stays pending and runs again later.

Cancelling a running job (``cancel``): an async task is cancelled at its next
``await`` and may clean up; a sync task runs in a thread, which can't be stopped, so it
has to ask (``ctx.raise_if_cancelled()``). A task that finishes anyway is
COMPLETED: the record says what happened, not what was wished for.

A shutdown mid-task records nothing: the job stays RUNNING
and its message pending, so it is delivered again and restarts.

Sequential and single-process here; ``worker.py`` adds concurrency and fleets.
"""

import asyncio
import json
import logging
import threading
import traceback
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import Any

from pydantic import ValidationError
from pydantic_core import to_jsonable_python

from core.redaction import redact_text
from job_queue.broker import StreamBroker
from job_queue.consumer import QueueConsumer, RejectMessage, RetryLater
from job_queue.jobs import Job, JobError, JobStatus
from job_queue.messages import PRIORITIES, Message
from job_queue.registry import JobCancelled, JobContext, TaskDefinition, TaskRegistry, UnknownTaskError
from job_queue.store import JobStore

logger = logging.getLogger(__name__)


@dataclass
class RunnerStats:
    completed: int = 0
    failed: int = 0  # gave up (dead-lettered)
    retried: int = 0  # failed attempts that will be retried
    duplicates: int = 0  # deliveries of jobs that had already finished
    cancelled: int = 0  # stopped while running


@dataclass
class _Execution:
    cancel: threading.Event = field(default_factory=threading.Event)
    task: asyncio.Task | None = None  # the running coroutine (async tasks only)


def _now() -> datetime:
    return datetime.now(UTC)


class JobRunner:
    def __init__(
        self,
        broker: StreamBroker,
        store: JobStore,
        registry: TaskRegistry,
        *,
        queue: str = "default",
        name: str,
        block_ms: int | None = None,
    ) -> None:
        self.store = store
        self.registry = registry
        self.settings = broker.settings
        self.name = name
        self.stats = RunnerStats()
        self.active: dict[str, _Execution] = {}  # jobs executing now, by id (reported in heartbeats)
        self.consumer = QueueConsumer(
            broker, queue, name, self.execute, block_ms=block_ms, count=1, priorities=PRIORITIES
        )

    async def run(self, stop: asyncio.Event | None = None) -> None:
        await self.consumer.run(stop)

    async def run_once(self, block_ms: int | None = 0) -> int:
        """Process whatever is available now (tests and the CLI's --max)."""
        await self.consumer.start()
        return await self.consumer.poll_once(block_ms)

    def cancel(self, job_id: str) -> None:
        """Ask a job running here to stop (idempotent)."""
        execution = self.active.get(job_id)
        if execution is None or execution.cancel.is_set():
            return
        logger.info("Cancelling running job %s", job_id)
        execution.cancel.set()
        if execution.task is not None:
            execution.task.cancel()

    async def execute(self, message: Message) -> None:
        job = await self.store.get(message.id)
        if job is None:
            raise RejectMessage("unknown_job", f"no job record for message {message.id}")
        if job.status.terminal:
            self.stats.duplicates += 1
            logger.info("Job %s is already %s; skipping duplicate delivery", job.id, job.status.value)
            return
        if job.cancel_requested_at is not None:  # asked to stop, but its worker died first
            await self._cancelled(job)
            return
        if job.status is JobStatus.RETRYING and message.retry < job.failures:
            # The message of the attempt that failed, delivered again: its worker
            # recorded the failure but died before scheduling the retry. Do that now.
            remaining = (job.next_attempt_at - _now()).total_seconds() if job.next_attempt_at else 0.0
            raise RetryLater(message.model_copy(update={"retry": job.failures}), max(remaining, 0.0))

        try:
            task = self.registry.get(job.task)
        except UnknownTaskError:
            await self._fail(job.id, JobError("unknown_task", f"task '{job.task}' is not registered on this worker"))
            return
        try:
            payload = task.validate_payload(job.payload)  # the row, not the message, is the source of truth
        except ValidationError as exc:
            problems = "; ".join(f"{'.'.join(map(str, e['loc']))}: {e['type']}" for e in exc.errors()[:5])
            await self._fail(job.id, JobError("invalid_payload", problems))
            return

        running = await self.store.mark_running(job.id, self.name, _now())
        if running is None:  # another process finished it in the meantime
            self.stats.duplicates += 1
            return
        interruptions = running.attempts - 1 - running.failures  # started, but neither failed nor finished
        if interruptions > self.settings.max_interruptions:
            await self._fail(job.id, JobError("worker_lost", f"interrupted {interruptions} times without finishing"))
            return
        if interruptions:
            logger.warning("Job %s restarted (attempt %d): %d earlier attempt(s) did not finish",
                           job.id, running.attempts, interruptions)

        execution = _Execution()
        context = JobContext(
            job_id=job.id, task=job.task, queue=job.queue, priority=job.priority, attempt=running.attempts,
            correlation_id=job.correlation_id, submitted_by=job.submitted_by,
            scheduled_for=job.scheduled_for, _cancel=execution.cancel,
        )
        args = (payload, context) if task.wants_context else (payload,)
        timeout = task.timeout_seconds or self.settings.default_task_timeout_seconds
        self.active[job.id] = execution
        try:
            await self._invoke(running, task, args, timeout, message, execution)
        finally:
            self.active.pop(job.id, None)

    async def _invoke(
        self, job: Job, task: TaskDefinition, args: tuple, timeout: float, message: Message,
        execution: _Execution,
    ) -> None:
        # A task of its own, so cancelling the job stops only the task function and
        # never the recording of its outcome.
        if task.is_async:
            work = execution.task = asyncio.create_task(task.func(*args))
        else:
            # In a thread, so a blocking task can't stall the event loop. A
            # timeout stops waiting for it but can't stop the thread itself.
            work = asyncio.create_task(asyncio.to_thread(task.func, *args))
        try:
            async with asyncio.timeout(timeout) as deadline:
                result = await work
        except TimeoutError as exc:
            # Either our deadline, or the task's own TimeoutError (e.g. an HTTP client).
            error = (
                JobError("TimeoutError", f"task exceeded its {timeout:g}s timeout")
                if deadline.expired() else _error(exc)
            )
            await self._attempt_failed(job, task, message, exc, error)
            return
        except (asyncio.CancelledError, JobCancelled) as exc:
            if asyncio.current_task().cancelling():
                raise  # the worker is shutting down
            if execution.cancel.is_set():
                await self._cancelled(job)
            else:  # raised by the task itself: a failure like any other
                await self._attempt_failed(job, task, message, exc, _error(exc))
            return
        except Exception as exc:
            await self._attempt_failed(job, task, message, exc, _error(exc))
            return

        await self.store.mark_completed(job.id, self._storable(result, job.id), _now())
        self.stats.completed += 1
        logger.info("Job %s (%s) completed", job.id, job.task)

    async def _attempt_failed(
        self, job: Job, task: TaskDefinition, message: Message, exc: BaseException, error: JobError
    ) -> None:
        """Retry later (raises RetryLater) or give up."""
        policy = task.retry_policy(self.settings)
        error = replace(error, kind=policy.classify(exc))
        failures = job.failures + 1
        if error.kind == "permanent" or failures >= job.max_attempts:
            await self._fail(job.id, error)
            return
        delay = policy.delay(failures, exc)
        now = _now()
        # Recorded first, then scheduled. If we die in between, the message is
        # still pending and execute() schedules the retry when it is redelivered.
        if await self.store.mark_retrying(job.id, error, now, now + timedelta(seconds=delay)) is None:
            await self._cancelled(job)  # cancelled while it ran (or another process moved it on)
            return
        self.stats.retried += 1
        logger.warning("Job %s failed (%d/%d): %s: %s; retrying in %.1fs",
                       job.id, failures, job.max_attempts, error.type, error.message, delay)
        raise RetryLater(message.model_copy(update={"retry": failures}), delay)

    async def _cancelled(self, job: Job) -> None:
        if await self.store.mark_cancelled(job.id, _now()) is None:
            self.stats.duplicates += 1
            return
        self.stats.cancelled += 1
        logger.info("Job %s (%s) cancelled", job.id, job.task)

    async def _fail(self, job_id: str, error: JobError) -> None:
        if await self.store.mark_failed(job_id, error, _now(), dead_letter=True) is None:
            self.stats.duplicates += 1
            return
        self.stats.failed += 1
        logger.warning("Job %s failed for good (%s): %s: %s", job_id, error.kind, error.type, error.message)

    def _storable(self, result: Any, job_id: str) -> Any:
        """A JSON-safe, size-limited result. Storage problems never change the job's outcome."""
        try:
            value = to_jsonable_python(result)
            text = json.dumps(value)
            size = len(text.encode())
            if "\\u0000" in text:
                raise ValueError("contains NUL")  # PostgreSQL's jsonb can't store it
        except (TypeError, ValueError):
            logger.warning("Job %s returned a result that isn't JSON-serialisable; not stored", job_id)
            return {"_omitted": "result is not JSON-serialisable"}
        if size > self.settings.max_result_bytes:
            logger.warning("Job %s returned %d bytes; not stored (limit %d)", job_id, size, self.settings.max_result_bytes)
            return {"_omitted": f"result was {size} bytes; the limit is {self.settings.max_result_bytes}"}
        return value


def _error(exc: BaseException) -> JobError:
    # PostgreSQL text can't hold NUL characters; an error that can't be stored
    # would leave the job stuck.
    trace = redact_text("".join(traceback.format_exception(exc))).replace("\x00", "")
    return JobError(type(exc).__name__[:200], redact_text(str(exc)).replace("\x00", "")[:1000], trace[-4000:])
