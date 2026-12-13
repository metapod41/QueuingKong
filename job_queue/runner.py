"""Executes jobs: the bridge between queue messages, the task registry and job records.

For each message (one at a time, highest priority lane first):

1. Load the job row. No row: the message wasn't created by the job API (or
   the row was removed), so it is quarantined (``unknown_job``).
2. Already COMPLETED or FAILED: a duplicate delivery (the worker finished it
   but crashed before acknowledging). Skip it: the job record makes the
   redelivery harmless *to the record*. Side effects of a task that ran
   twice are the task's business (idempotency, Brick 15).
3. Unknown task name, or a payload the task's model rejects: FAILED (these
   can never succeed, so running or retrying is pointless).
4. PENDING (or RUNNING after a worker died) -> RUNNING, attempts + 1.
5. Call the task under a timeout. Return value -> COMPLETED with the result;
   exception or timeout -> FAILED with the error type, message and a
   truncated traceback (credentials masked).
6. The message is acknowledged once the outcome is recorded. If recording
   fails (database down), the message stays pending and runs again later.

A shutdown mid-task (cancellation) records nothing: the job stays RUNNING
and its message pending, so it is delivered again and restarts.

Sequential and single-process here; concurrent worker fleets are Brick 12,
retries Brick 13.
"""

import asyncio
import json
import logging
import traceback
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from pydantic import ValidationError
from pydantic_core import to_jsonable_python

from core.redaction import redact_text
from job_queue.broker import StreamBroker
from job_queue.consumer import QueueConsumer, RejectMessage
from job_queue.jobs import JobError
from job_queue.messages import PRIORITIES, Message
from job_queue.registry import JobContext, TaskRegistry, UnknownTaskError
from job_queue.store import JobStore

logger = logging.getLogger(__name__)


@dataclass
class RunnerStats:
    completed: int = 0
    failed: int = 0
    duplicates: int = 0  # deliveries of jobs that had already finished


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
        self.active: set[str] = set()  # ids of jobs executing now (reported in heartbeats)
        self.consumer = QueueConsumer(
            broker, queue, name, self.execute, block_ms=block_ms, count=1, priorities=PRIORITIES
        )

    async def run(self, stop: asyncio.Event | None = None) -> None:
        await self.consumer.run(stop)

    async def run_once(self, block_ms: int | None = 0) -> int:
        """Process whatever is available now (tests and the CLI's --max)."""
        await self.consumer.start()
        return await self.consumer.poll_once(block_ms)

    async def execute(self, message: Message) -> None:
        job = await self.store.get(message.id)
        if job is None:
            raise RejectMessage("unknown_job", f"no job record for message {message.id}")
        if job.status.terminal:
            self.stats.duplicates += 1
            logger.info("Job %s is already %s; skipping duplicate delivery", job.id, job.status.value)
            return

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
        if running.attempts > 1:
            logger.warning("Job %s restarted (attempt %d): a previous attempt did not finish", job.id, running.attempts)

        context = JobContext(
            job_id=job.id, task=job.task, queue=job.queue, priority=job.priority, attempt=running.attempts,
            correlation_id=job.correlation_id, submitted_by=job.submitted_by,
        )
        args = (payload, context) if task.wants_context else (payload,)
        timeout = task.timeout_seconds or self.settings.default_task_timeout_seconds
        self.active.add(job.id)
        try:
            await self._invoke(job, task, args, timeout)
        finally:
            self.active.discard(job.id)

    async def _invoke(self, job, task, args: tuple, timeout: float) -> None:  # noqa: ANN001
        try:
            async with asyncio.timeout(timeout) as deadline:
                if task.is_async:
                    result = await task.func(*args)
                else:
                    # In a thread, so a blocking task can't stall the event loop. A
                    # timeout stops waiting for it but can't stop the thread itself.
                    result = await asyncio.to_thread(task.func, *args)
        except TimeoutError as exc:
            if deadline.expired():
                await self._fail(job.id, JobError("TimeoutError", f"task exceeded its {timeout:g}s timeout"))
            else:  # the task's own TimeoutError (e.g. from an HTTP client)
                await self._fail(job.id, _error(exc))
            return
        except Exception as exc:
            await self._fail(job.id, _error(exc))
            return

        await self.store.mark_completed(job.id, self._storable(result, job.id), _now())
        self.stats.completed += 1
        logger.info("Job %s (%s) completed", job.id, job.task)

    async def _fail(self, job_id: str, error: JobError) -> None:
        await self.store.mark_failed(job_id, error, _now())
        self.stats.failed += 1
        logger.warning("Job %s failed: %s: %s", job_id, error.type, error.message)

    def _storable(self, result: Any, job_id: str) -> Any:
        """A JSON-safe, size-limited result. Storage problems never change the job's outcome."""
        try:
            value = to_jsonable_python(result)
            size = len(json.dumps(value).encode())
        except (TypeError, ValueError):
            logger.warning("Job %s returned a result that isn't JSON-serialisable; not stored", job_id)
            return {"_omitted": "result is not JSON-serialisable"}
        if size > self.settings.max_result_bytes:
            logger.warning("Job %s returned %d bytes; not stored (limit %d)", job_id, size, self.settings.max_result_bytes)
            return {"_omitted": f"result was {size} bytes; the limit is {self.settings.max_result_bytes}"}
        return value


def _error(exc: BaseException) -> JobError:
    trace = redact_text("".join(traceback.format_exception(exc)))
    return JobError(type(exc).__name__, redact_text(str(exc))[:1000], trace[-4000:])
