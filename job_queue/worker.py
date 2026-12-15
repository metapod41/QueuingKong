"""A worker process: runs jobs concurrently, heartbeats, obeys commands, shuts down gracefully.

Lifecycle::

    starting -> running <-> paused
                   |
                   v
               draining -> stopped

* **Identity**: the worker's name is its consumer name in the queue's
  consumer group and its key in the worker registry. A live name can't be
  started twice (name lock, see ``workers.py``).
* **Capacity**: at most ``concurrency`` jobs run at once. The worker only
  claims as many messages as it has free slots, so messages are never
  claimed by a busy worker while an idle one waits: the queue does the load
  balancing (pull model).
* **Heartbeat**: every ``worker_heartbeat_seconds`` the worker renews its name
  lock, publishes its status (state, active jobs, counters) and picks up a
  pending command (pause, resume, drain).
* **Retries**: every ``retry_poll_seconds`` the worker moves retries whose delay
  is over from the delayed set into the queue (atomic, so all workers may do it).
* **Cancellation**: every ``cancel_poll_seconds`` the worker asks the database
  whether any job it is running should stop.
* **Shutdown** (signal, ``drain`` command, or lost name lock): stop claiming
  messages, let running jobs finish for up to ``worker_shutdown_timeout_seconds``,
  then cancel the rest. A cancelled job stays RUNNING with its message
  pending: it runs again when a worker with this name restarts (or, in Brick
  15, when another worker reclaims it). Then deregister and release the name.

Concurrency is asyncio tasks inside one process (jobs are mostly I/O-bound;
sync tasks already run in threads). For more CPU, run more processes:
``python -m job_queue worker --processes N`` (see ``supervisor.py``).
"""

import asyncio
import contextlib
import logging
import os
import socket
import uuid
from datetime import UTC, datetime

from redis.exceptions import RedisError
from sqlalchemy.exc import SQLAlchemyError

from core import __version__
from job_queue.broker import Entry, StreamBroker
from job_queue.registry import TaskRegistry
from job_queue.runner import JobRunner
from job_queue.store import JobStore
from job_queue.workers import Command, WorkerInfo, WorkerRegistry, WorkerState

logger = logging.getLogger(__name__)


def default_worker_name() -> str:
    return f"{socket.gethostname()}-{os.getpid()}"


class Worker:
    def __init__(
        self,
        broker: StreamBroker,
        store: JobStore,
        tasks: TaskRegistry,
        workers: WorkerRegistry,
        *,
        name: str,
        queue: str = "default",
        concurrency: int | None = None,
    ) -> None:
        self.settings = broker.settings
        self.name = name
        self.queue = queue
        self.workers = workers
        self.concurrency = concurrency or self.settings.worker_concurrency
        self.runner = JobRunner(broker, store, tasks, queue=queue, name=name)
        self.consumer = self.runner.consumer
        self.state: WorkerState = "starting"
        self.started_at = datetime.now(UTC)
        self.stop_reason: str | None = None
        self._token = uuid.uuid4().hex
        self._stop = asyncio.Event()
        self._background_done = asyncio.Event()
        self._resumed = asyncio.Event()
        self._resumed.set()
        self._active: set[asyncio.Task[None]] = set()
        self.peak_active = 0

    # --- Control ----------------------------------------------------------------------------

    def request_stop(self, reason: str = "requested") -> None:
        if not self._stop.is_set():
            self.stop_reason = reason
            logger.info("Worker '%s' stopping (%s)", self.name, reason)
            self._stop.set()
            self._resumed.set()  # wake a paused loop so it can exit

    def pause(self) -> None:
        """Stop claiming new messages (running jobs continue).

        Takes effect at the next claim: a read already waiting (at most a
        second) may still deliver one batch, which is then processed, because
        claimed messages belong to this worker.
        """
        if self.state == "running":
            self.state = "paused"
            self._resumed.clear()
            logger.info("Worker '%s' paused: no new jobs will be claimed", self.name)

    def resume(self) -> None:
        if self.state == "paused":
            self.state = "running"
            self._resumed.set()
            logger.info("Worker '%s' resumed", self.name)

    def apply(self, command: Command) -> None:
        if command == "pause":
            self.pause()
        elif command == "resume":
            self.resume()
        elif command == "drain":
            self.request_stop("drain command")

    # --- Status -----------------------------------------------------------------------------

    def info(self) -> WorkerInfo:
        return WorkerInfo(
            id=self.name, hostname=socket.gethostname(), pid=os.getpid(), queue=self.queue,
            priorities=list(self.consumer.priorities), concurrency=self.concurrency, state=self.state,
            active=len(self._active), active_jobs=sorted(self.runner.active)[:50],
            completed=self.runner.stats.completed, failed=self.runner.stats.failed,
            retried=self.runner.stats.retried, cancelled=self.runner.stats.cancelled,
            started_at=self.started_at, version=__version__,
        )

    async def _heartbeat_once(self) -> None:
        if not await self.workers.renew_name(self.name, self._token):
            # Someone else holds our name: we were presumed dead (unreachable or
            # frozen for longer than the stale timeout) and replaced. Step aside.
            logger.error("Worker '%s' lost its name lock to another process; stopping", self.name)
            self.request_stop("name taken over")
            return
        command = await self.workers.take_command(self.name)
        if command is not None:
            logger.info("Worker '%s' received command '%s'", self.name, command)
            self.apply(command)
        await self.workers.heartbeat(self.info())

    async def _heartbeats(self) -> None:
        # Keeps beating while draining, so the worker isn't reported stale.
        # Ended cooperatively by run(), never cancelled in the middle of a Redis
        # command (a cancelled command can leave a connection mid-reply).
        while not self._background_done.is_set():
            try:
                await self._heartbeat_once()
            except (RedisError, OSError) as exc:
                logger.warning("Heartbeat failed (%s); will retry", type(exc).__name__)
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._background_done.wait(), timeout=self.settings.worker_heartbeat_seconds)

    async def _promotions(self) -> None:
        while not self._background_done.is_set():
            try:
                while await self.consumer.broker.promote_due(self.queue) == 100:
                    pass  # a full batch: there may be more
            except (RedisError, OSError) as exc:
                logger.warning("Could not check for due retries (%s); will retry", type(exc).__name__)
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._background_done.wait(), timeout=self.settings.retry_poll_seconds)

    async def _cancellations(self) -> None:
        # Asked of the database, not signalled through Redis: the request is stored
        # on the job row, so it can't be lost, and an idle worker asks nothing.
        while not self._background_done.is_set():
            if self.runner.active:
                try:
                    for job_id in await self.runner.store.cancel_requested(list(self.runner.active)):
                        self.runner.cancel(job_id)
                except (SQLAlchemyError, OSError) as exc:
                    logger.warning("Could not check for cancelled jobs (%s); will retry", type(exc).__name__)
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._background_done.wait(), timeout=self.settings.cancel_poll_seconds)

    # --- Running ----------------------------------------------------------------------------

    async def _run_entry(self, entry: Entry) -> None:
        try:
            await self.consumer.process(entry)
        except Exception:  # Redis/database trouble while recording: the message stays pending
            logger.exception("Could not finish message %s; it stays pending", entry.stream_id)

    def _spawn(self, entry: Entry) -> None:
        task = asyncio.create_task(self._run_entry(entry), name=f"job:{entry.stream_id}")
        self._active.add(task)
        self.peak_active = max(self.peak_active, len(self._active))
        task.add_done_callback(self._active.discard)

    async def _claim_loop(self) -> None:
        # Short blocking reads, so a stop request is noticed within a second
        # without cancelling a read (a cancelled XREADGROUP may already have
        # claimed messages that would then sit unprocessed until a restart).
        block_ms = min(self.settings.read_block_ms, 1000)
        while not self._stop.is_set():
            if not self._resumed.is_set():
                await self._resumed.wait()
                continue
            free = self.concurrency - len(self._active)
            if free <= 0:
                await asyncio.wait(self._active, return_when=asyncio.FIRST_COMPLETED)
                continue
            try:
                entries = await self.consumer.fetch(count=free, block_ms=block_ms)
            except (RedisError, OSError) as exc:
                logger.warning("Queue read failed (%s); retrying", type(exc).__name__)
                await asyncio.sleep(1.0)
                continue
            for entry in entries:
                self._spawn(entry)

    async def _drain(self) -> None:
        self.state = "draining"
        with contextlib.suppress(RedisError, OSError):
            await self.workers.heartbeat(self.info())
        if self._active:
            logger.info("Waiting up to %.0fs for %d running job(s)", self.settings.worker_shutdown_timeout_seconds,
                        len(self._active))
            _, unfinished = await asyncio.wait(set(self._active), timeout=self.settings.worker_shutdown_timeout_seconds)
            if unfinished:
                logger.warning("Cancelling %d job(s) still running at the shutdown deadline; they will run again",
                               len(unfinished))
                for task in unfinished:
                    task.cancel()
                await asyncio.gather(*unfinished, return_exceptions=True)

    async def run(self) -> None:
        """Run until stopped. Raises WorkerNameInUse if the name is taken by a live worker."""
        await self.workers.acquire_name(self.name, self._token)
        background: asyncio.Future | None = None
        try:
            await self.consumer.start()
            background = asyncio.gather(
                asyncio.create_task(self._heartbeats(), name=f"heartbeat:{self.name}"),
                asyncio.create_task(self._promotions(), name=f"retries:{self.name}"),
                asyncio.create_task(self._cancellations(), name=f"cancellations:{self.name}"),
                return_exceptions=True,  # an unexpected error must not skip deregistration below
            )
            recovered = await self.consumer.recover_pending()  # this name's unacknowledged messages
            if recovered:
                logger.info("Worker '%s' resumed %d unacknowledged message(s)", self.name, recovered)
            if self.state == "starting":
                self.state = "running"
            logger.info("Worker '%s' running jobs from '%s' (concurrency %d)", self.name, self.queue, self.concurrency)
            await self._claim_loop()
            await self._drain()
        finally:
            self.state = "stopped"
            self._stop.set()
            self._background_done.set()
            if background is not None:
                try:
                    for outcome in await asyncio.wait_for(asyncio.shield(background), timeout=10):
                        if isinstance(outcome, Exception):
                            logger.error("A background loop of worker '%s' died", self.name, exc_info=outcome)
                except (TimeoutError, asyncio.CancelledError):
                    background.cancel()  # last resort: a heartbeat stuck on a hung Redis
            with contextlib.suppress(RedisError, OSError):
                await self.workers.deregister(self.name)
                await self.workers.release_name(self.name, self._token)
            logger.info("Worker '%s' stopped (%s): %d completed, %d failed", self.name, self.stop_reason or "-",
                        self.runner.stats.completed, self.runner.stats.failed)
