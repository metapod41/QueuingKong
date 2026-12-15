"""The scheduler process: ``python -m job_queue scheduler``.

Every ``QUEUE_SCHEDULER_POLL_SECONDS``:

1. **Fire** recurring schedules that are due: each occurrence becomes a
   SCHEDULED job row, in the transaction that advances the schedule.
2. **Promote** SCHEDULED jobs whose time has come: publish the message to its
   priority lane and mark the job PENDING.

Why the waiting jobs are in PostgreSQL and not in a Redis sorted set (which
the much shorter retry delays use): they may wait for months, must be
listable and cancellable, and must survive the loss of Redis; a partial index
makes "what is due?" cheap. The price is up to one poll interval of delay.

**Recovery** needs no special code, because the scheduler keeps no state. It can
be killed at any point: what wasn't committed is still due, and is found again
by its successor or by another scheduler running at the same time. The one step
spanning two systems is safe to repeat: ``publish_once`` ignores a job that is
already queued. Occurrences missed while no scheduler ran are handled
by each schedule's misfire policy (``schedules.py``).

Any number of schedulers can run at once (``SKIP LOCKED``); two are enough for
high availability. There is no leader, so there is no failover delay. They
use their machine's clock: keep it synchronised (NTP), or a fast clock
fires early by its error.
"""

import asyncio
import contextlib
import logging
import os
import socket
from collections.abc import Callable
from datetime import UTC, datetime
from functools import partial

from pydantic import BaseModel
from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy.exc import SQLAlchemyError

from core import __version__
from job_queue.broker import QueueFull
from job_queue.config import QueueSettings
from job_queue.jobs import Job, JobError
from job_queue.manager import QueueManager
from job_queue.messages import MessageTooLarge
from job_queue.schedule_store import ScheduleStore
from job_queue.schedules import Plan, Schedule, plan
from job_queue.store import Lane

logger = logging.getLogger(__name__)

BATCH = 100  # rows locked per transaction: small, so a transaction stays short


class SchedulerInfo(BaseModel):
    id: str
    hostname: str
    pid: int
    started_at: datetime
    last_tick_at: datetime
    fired: int  # jobs created from recurring schedules
    promoted: int  # due jobs queued
    version: str


class SchedulerRegistry:
    """Live schedulers, for monitoring only: each keeps a Redis key that expires without it."""

    def __init__(self, redis: Redis, settings: QueueSettings) -> None:
        self.redis = redis
        self.prefix = f"{settings.key_prefix}:scheduler"
        self.index = f"{settings.key_prefix}:schedulers"
        self.ttl_ms = int(max(settings.scheduler_poll_seconds * 5, 15) * 1000)

    async def beat(self, info: SchedulerInfo) -> None:
        async with self.redis.pipeline(transaction=False) as pipe:
            pipe.set(f"{self.prefix}:{info.id}", info.model_dump_json(), px=self.ttl_ms)
            pipe.zadd(self.index, {info.id: info.last_tick_at.timestamp()})
            await pipe.execute()

    async def remove(self, name: str) -> None:
        async with self.redis.pipeline(transaction=False) as pipe:
            pipe.delete(f"{self.prefix}:{name}")
            pipe.zrem(self.index, name)
            await pipe.execute()

    async def running(self) -> list[SchedulerInfo]:
        names = [n.decode() if isinstance(n, bytes) else n for n in await self.redis.zrange(self.index, 0, -1)]
        if not names:
            return []
        records = await self.redis.mget([f"{self.prefix}:{n}" for n in names])
        if gone := [n for n, record in zip(names, records) if record is None]:
            await self.redis.zrem(self.index, *gone)
        return sorted((SchedulerInfo.model_validate_json(r) for r in records if r is not None), key=lambda i: i.id)


class Scheduler:
    def __init__(
        self, manager: QueueManager, schedules: ScheduleStore, *, name: str,
        clock: Callable[[], datetime] = partial(datetime.now, UTC),
    ) -> None:
        self.name = name
        self.manager = manager
        self.jobs = manager.store
        self.schedules = schedules
        self.broker = manager.broker
        self.settings = manager.broker.settings
        self.registry = SchedulerRegistry(self.broker.redis, self.settings)
        self.clock = clock
        self.started_at = datetime.now(UTC)
        self.fired = 0
        self.promoted = 0
        self._stop = asyncio.Event()

    def request_stop(self, reason: str = "requested") -> None:
        if not self._stop.is_set():
            logger.info("Scheduler '%s' stopping (%s)", self.name, reason)
            self._stop.set()

    # --- Recurring schedules ----------------------------------------------------------------

    async def fire(self) -> list[Job]:
        """Create the jobs of every schedule that is due."""
        now = self.clock()

        def planner(schedule: Schedule, roles: frozenset[str] | None, active: bool) -> Plan:
            return plan(schedule, now, owner_roles=roles, previous_active=active,
                        registry=self.manager.registry, settings=self.settings)

        created: list[Job] = []
        handled = BATCH
        while handled == BATCH:
            handled, jobs = await self.schedules.fire_due(now, BATCH, planner)
            created += jobs
            self.fired += len(jobs)
        for job in created:
            logger.info("Schedule %s created job %s (%s) for %s", job.schedule_id, job.id, job.task, job.scheduled_for)
        return created

    # --- Due jobs ---------------------------------------------------------------------------

    async def promote(self) -> int:
        """Queue every job whose time has come. Returns how many."""
        now, total = self.clock(), 0
        blocked: set[Lane] = set()  # full lanes: their jobs wait, the other lanes' don't
        too_large: list[Job] = []

        async def publish(job: Job) -> bool:
            lane = (job.queue, job.priority)
            if lane in blocked:
                return False
            try:
                await self.broker.publish_once(self.manager.message(job))
                return True
            except QueueFull:
                blocked.add(lane)
                logger.warning("Lane %s/%s is full; its due jobs have to wait", *lane)
            except MessageTooLarge:  # the limit was lowered after the job was accepted
                too_large.append(job)
            return False

        while True:
            known_blocked = len(blocked)
            promoted = await self.jobs.promote_scheduled(now, BATCH, publish, blocked)
            total += len(promoted)
            self.promoted += len(promoted)
            if promoted:
                # Only after the commit: until then the marker prevents a second message.
                await self.broker.forget_published((job.queue, job.id) for job in promoted)
            rejected, too_large[:] = list(too_large), []
            for job in rejected:
                error = JobError("enqueue_failed", "the message exceeds the size limit")
                await self.jobs.mark_failed(job.id, error, now, dead_letter=True)
            if not promoted and not rejected and len(blocked) == known_blocked:
                return total

    # --- Process ----------------------------------------------------------------------------

    def info(self) -> SchedulerInfo:
        return SchedulerInfo(
            id=self.name, hostname=socket.gethostname(), pid=os.getpid(), started_at=self.started_at,
            last_tick_at=datetime.now(UTC), fired=self.fired, promoted=self.promoted, version=__version__,
        )

    async def tick(self) -> None:
        await self.fire()
        await self.promote()

    async def run(self) -> None:
        logger.info("Scheduler '%s' running (every %gs)", self.name, self.settings.scheduler_poll_seconds)
        while not self._stop.is_set():
            try:
                await self.tick()
                await self.registry.beat(self.info())
            except (SQLAlchemyError, RedisError, OSError) as exc:
                # Nothing is lost: whatever wasn't committed is still due.
                logger.warning("Scheduler tick failed (%s); will retry", type(exc).__name__)
            except Exception:  # a bug must not end scheduling for everyone
                logger.exception("Scheduler tick failed; will retry")
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stop.wait(), timeout=self.settings.scheduler_poll_seconds)
        with contextlib.suppress(RedisError, OSError):
            await self.registry.remove(self.name)
        logger.info("Scheduler '%s' stopped: %d fired, %d promoted", self.name, self.fired, self.promoted)
