"""Batched, non-blocking recording of API usage.

Writing a row inside every request would add a database round trip (and a
dependency on the database being up) to every proxied call. Instead:

* ``record()`` appends to an in-memory buffer: no I/O, no await.
* A background task flushes the buffer every ``flush_interval`` seconds, or as
  soon as ``batch_size`` records are waiting, with one multi-row INSERT.
* If the database is unavailable, records stay buffered and are retried on
  the next flush. The buffer is bounded (``buffer_limit``): beyond it the
  oldest records are dropped and counted, so an outage can't exhaust memory.
* At shutdown the remaining records are flushed.

What is stored is deliberately minimal: method, path (no query string, which
may contain secrets), its endpoint template, status, a machine-readable error
code for failures, duration, the caller's user and key ids, the client IP
bucket, and the request and correlation IDs that link the row to the logs.
No headers, no bodies.
"""

import asyncio
import contextlib
import logging
from collections import deque
from dataclasses import asdict, dataclass
from datetime import datetime
from typing import Protocol
from uuid import UUID

from sqlalchemy import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from database.models import ApiUsageRow

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class UsageRecord:
    occurred_at: datetime
    route_name: str
    method: str
    path: str
    status_code: int
    duration_ms: int
    user_id: UUID | None = None
    api_key_id: str | None = None
    client_ip: str | None = None
    endpoint: str | None = None  # path template, e.g. /api/users/{id}
    error_code: str | None = None  # e.g. rate_limited, upstream_timeout (None for success)
    request_id: str | None = None
    correlation_id: str | None = None


class UsageStore(Protocol):
    async def insert_many(self, records: list[UsageRecord]) -> None: ...


class InMemoryUsageStore:
    """Development and tests only. Bounded: the oldest rows are discarded."""

    def __init__(self, limit: int = 100_000) -> None:
        self.rows: deque[tuple[int, UsageRecord]] = deque(maxlen=limit)  # (id, record), ids increasing
        self._next_id = 1

    @property
    def records(self) -> list[UsageRecord]:
        return [record for _, record in self.rows]

    async def insert_many(self, records: list[UsageRecord]) -> None:
        for record in records:
            self.rows.append((self._next_id, record))
            self._next_id += 1


class SqlUsageStore:
    def __init__(self, sessions: async_sessionmaker[AsyncSession]) -> None:
        self._sessions = sessions

    async def insert_many(self, records: list[UsageRecord]) -> None:
        async with self._sessions.begin() as session:
            # One INSERT with many parameter sets (executemany), not one round trip per row.
            await session.execute(insert(ApiUsageRow), [asdict(record) for record in records])


class UsageRecorder:
    def __init__(
        self,
        store: UsageStore,
        *,
        flush_interval: float = 2.0,
        batch_size: int = 500,
        buffer_limit: int = 10_000,
        enabled: bool = True,
    ) -> None:
        self._store = store
        self._interval = flush_interval
        self._batch_size = batch_size
        self._buffer: deque[UsageRecord] = deque(maxlen=buffer_limit)
        self.enabled = enabled
        self.dropped = 0
        # asyncio primitives bind to the event loop that first uses them, so they
        # are created in start() (inside the running loop), not here: the same
        # app may be started more than once (tests, reloads), each on a new loop.
        self._wake: asyncio.Event | None = None
        self._flush_lock: asyncio.Lock | None = None
        self._task: asyncio.Task[None] | None = None

    def record(self, record: UsageRecord) -> None:
        if not self.enabled:
            return
        if len(self._buffer) == self._buffer.maxlen:
            self.dropped += 1  # deque(maxlen) silently drops the oldest; count it
        self._buffer.append(record)
        if len(self._buffer) >= self._batch_size and self._wake is not None:
            self._wake.set()

    @property
    def pending(self) -> int:
        return len(self._buffer)

    async def flush(self) -> int:
        """Write everything buffered. Returns how many records were written."""
        written = 0
        if self._flush_lock is None:
            self._flush_lock = asyncio.Lock()
        # One flush at a time: the periodic task and a shutdown flush must not interleave.
        async with self._flush_lock:
            while self._buffer:
                batch = [self._buffer.popleft() for _ in range(min(self._batch_size, len(self._buffer)))]
                try:
                    await self._store.insert_many(batch)
                except Exception as exc:
                    # Put the batch back (in order) for the next attempt; keep serving.
                    self._buffer.extendleft(reversed(batch))
                    logger.warning("Could not store %d usage records (%s); will retry", len(batch), type(exc).__name__)
                    break
                written += len(batch)
        return written

    async def _loop(self) -> None:
        assert self._wake is not None
        while True:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._wake.wait(), timeout=self._interval)
            self._wake.clear()
            await self.flush()

    def start(self) -> None:
        self._wake = asyncio.Event()
        self._flush_lock = asyncio.Lock()
        if self.enabled:
            self._task = asyncio.create_task(self._loop(), name="usage-recorder")

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None
        await self.flush()
        if self.dropped:
            logger.warning("%d usage records were dropped (buffer full)", self.dropped)
