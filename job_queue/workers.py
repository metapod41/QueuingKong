"""The worker registry in Redis: who is running, what they're doing, are they alive.

Per worker (``<id>`` is its name, which is also its consumer name in the
queue's consumer group):

* ``<prefix>:worker:<id>:lock``: the **name lock**, holding a random token
  unique to the running process, with a TTL of ``worker_stale_after_seconds``
  renewed by every heartbeat. A second process with the same name is refused
  while the first is alive. Two processes sharing one consumer name would
  share one pending list and confuse each other's recovery. If a worker stops
  heartbeating (crashed, frozen, partitioned), the lock expires and a
  replacement may take the name, picking up its pending messages.
* ``<prefix>:worker:<id>``: its latest **status record** (JSON), expiring
  ``worker_record_ttl_seconds`` after the last heartbeat.
* ``<prefix>:workers``: a sorted set of worker ids scored by last heartbeat,
  for listing.
* ``<prefix>:worker:<id>:command``: a pending **command** (``pause``,
  ``resume``, ``drain``) left by the management API; the worker picks it up on
  its next heartbeat. A key rather than Pub/Sub, so a command sent while the
  worker is briefly disconnected isn't lost.

Health is computed from the age of the last heartbeat **on the Redis server's
clock** (``TIME``), for both writing heartbeats and judging them, so clock
skew between machines can't make a worker look dead or alive.
"""

import json
from datetime import UTC, datetime
from typing import Literal

from pydantic import BaseModel
from redis.asyncio import Redis

from job_queue.config import QueueSettings

WorkerState = Literal["starting", "running", "paused", "draining", "stopped"]
Command = Literal["pause", "resume", "drain"]
WORKER_ID = r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$"

# Take the name, or keep it if we already hold it.
_ACQUIRE = """
if redis.call('SET', KEYS[1], ARGV[1], 'NX', 'PX', ARGV[2]) then
  return 1
end
if redis.call('GET', KEYS[1]) == ARGV[1] then
  redis.call('PEXPIRE', KEYS[1], ARGV[2])
  return 1
end
return 0
"""

# Extend our lock. If it expired (we were unreachable too long) and nobody took
# it, take it back. If someone else holds it, we have been replaced: return 0.
_RENEW = """
local holder = redis.call('GET', KEYS[1])
if holder == ARGV[1] then
  redis.call('PEXPIRE', KEYS[1], ARGV[2])
  return 1
end
if not holder then
  redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
  return 1
end
return 0
"""

# Release only our own lock (never a successor's).
_RELEASE = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
"""

_TAKE = """
local value = redis.call('GET', KEYS[1])
if value then
  redis.call('DEL', KEYS[1])
end
return value
"""


class WorkerNameInUse(RuntimeError):
    def __init__(self, name: str) -> None:
        super().__init__(f"a live worker named '{name}' is already running")
        self.name = name


class WorkerInfo(BaseModel):
    id: str
    hostname: str
    pid: int
    queue: str
    priorities: list[str]
    concurrency: int
    state: WorkerState
    active: int  # jobs running now
    active_jobs: list[str]
    completed: int
    failed: int
    retried: int = 0
    cancelled: int = 0
    started_at: datetime
    last_heartbeat: datetime | None = None  # set by the registry, on Redis's clock
    version: str


class WorkerStatus(WorkerInfo):
    health: Literal["healthy", "stale"]
    heartbeat_age_seconds: float


class WorkerRegistry:
    def __init__(self, redis: Redis, settings: QueueSettings) -> None:
        self.redis = redis
        self.settings = settings
        self._acquire = redis.register_script(_ACQUIRE)
        self._renew = redis.register_script(_RENEW)
        self._release = redis.register_script(_RELEASE)
        self._take = redis.register_script(_TAKE)

    # --- Keys -----------------------------------------------------------------------------

    @property
    def index_key(self) -> str:
        return f"{self.settings.key_prefix}:workers"

    def record_key(self, worker_id: str) -> str:
        return f"{self.settings.key_prefix}:worker:{worker_id}"

    def lock_key(self, worker_id: str) -> str:
        return f"{self.record_key(worker_id)}:lock"

    def command_key(self, worker_id: str) -> str:
        return f"{self.record_key(worker_id)}:command"

    @property
    def _lock_ms(self) -> int:
        return int(self.settings.worker_stale_after_seconds * 1000)

    @property
    def _record_ms(self) -> int:
        return int(self.settings.worker_record_ttl_seconds * 1000)

    async def now(self) -> datetime:
        seconds, micros = await self.redis.time()
        return datetime.fromtimestamp(seconds + micros / 1_000_000, UTC)

    # --- Used by workers ------------------------------------------------------------------

    async def acquire_name(self, worker_id: str, token: str) -> None:
        if not await self._acquire(keys=[self.lock_key(worker_id)], args=[token, self._lock_ms]):
            raise WorkerNameInUse(worker_id)

    async def renew_name(self, worker_id: str, token: str) -> bool:
        return bool(await self._renew(keys=[self.lock_key(worker_id)], args=[token, self._lock_ms]))

    async def release_name(self, worker_id: str, token: str) -> None:
        await self._release(keys=[self.lock_key(worker_id)], args=[token])

    async def heartbeat(self, info: WorkerInfo) -> WorkerInfo:
        now = await self.now()
        info = info.model_copy(update={"last_heartbeat": now})
        async with self.redis.pipeline(transaction=False) as pipe:
            pipe.set(self.record_key(info.id), info.model_dump_json(), px=self._record_ms)
            pipe.zadd(self.index_key, {info.id: now.timestamp()})
            await pipe.execute()
        return info

    async def take_command(self, worker_id: str) -> Command | None:
        value = await self._take(keys=[self.command_key(worker_id)])
        if value is None:
            return None
        command = value.decode() if isinstance(value, bytes) else str(value)
        return command if command in ("pause", "resume", "drain") else None  # type: ignore[return-value]

    async def deregister(self, worker_id: str) -> None:
        async with self.redis.pipeline(transaction=False) as pipe:
            pipe.delete(self.record_key(worker_id), self.command_key(worker_id))
            pipe.zrem(self.index_key, worker_id)
            await pipe.execute()

    # --- Used by the management API -------------------------------------------------------

    def _status(self, info: WorkerInfo, now: datetime) -> WorkerStatus:
        age = max((now - info.last_heartbeat).total_seconds(), 0.0) if info.last_heartbeat else float("inf")
        health = "healthy" if age <= self.settings.worker_stale_after_seconds else "stale"
        return WorkerStatus(**info.model_dump(), health=health, heartbeat_age_seconds=round(age, 3))

    async def list(self) -> list[WorkerStatus]:
        ids = [i.decode() if isinstance(i, bytes) else i for i in await self.redis.zrange(self.index_key, 0, -1)]
        if not ids:
            return []
        records = await self.redis.mget([self.record_key(i) for i in ids])
        expired = [i for i, record in zip(ids, records) if record is None]
        if expired:  # their records timed out: forget them
            await self.redis.zrem(self.index_key, *expired)
        now = await self.now()
        workers = [self._status(WorkerInfo.model_validate(json.loads(r)), now) for r in records if r is not None]
        return sorted(workers, key=lambda w: w.id)

    async def get(self, worker_id: str) -> WorkerStatus | None:
        record = await self.redis.get(self.record_key(worker_id))
        if record is None:
            return None
        return self._status(WorkerInfo.model_validate(json.loads(record)), await self.now())

    async def send_command(self, worker_id: str, command: Command) -> None:
        await self.redis.set(self.command_key(worker_id), command, px=self._record_ms)

    async def remove(self, worker_id: str) -> None:
        """Forget a dead worker's record (its lock has already expired)."""
        await self.deregister(worker_id)
