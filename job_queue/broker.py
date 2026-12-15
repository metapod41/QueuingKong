"""Redis Streams broker: one stream per queue, one consumer group per stream.

Why Streams (compared in docs/architecture.md):

* **Lists** (LPUSH + BRPOP) remove a message the moment it is read: if the
  consumer crashes before finishing, the message is gone (at-most-once).
  The reliable-list pattern (BLMOVE into a per-consumer list) works, but
  acknowledgement, crash recovery, delivery counts and inspection all have to
  be built by hand.
* **Pub/Sub** keeps nothing: a message sent while no subscriber is listening
  is lost. Fine for notifications, wrong for jobs.
* **Sorted sets** order by score, which suits "what is due?" (waiting retries
  use one), not a FIFO work queue on their own.
* **Streams with a consumer group** give everything a work queue needs
  natively: append-only FIFO log, each message delivered to one consumer of
  the group, a *pending entries list* (PEL) of delivered-but-unacknowledged
  messages with delivery counts and idle times, explicit ``XACK``, re-reading
  of a consumer's own pending messages after a restart, ``XCLAIM`` for taking
  over a crashed consumer's messages (Brick 15), and ``XINFO``/``XPENDING``
  for inspection. Delivery is **at-least-once**.

Keys use a hash tag (``qk:queue:{default}``): a queue's stream and its
malformed-message stream hash to the same Redis Cluster slot, so the Lua
scripts that touch both stay valid if the deployment moves to a cluster.

Priority lanes (Brick 11): each queue has three streams, ``qk:queue:{default}``
(normal, the Brick 10 key), ``qk:queue:{default}:high`` and
``qk:queue:{default}:low``. The shared hash tag keeps all of a queue's lanes in
one slot, so one ``XREADGROUP`` can block on all three. Which lane a message
goes to is chosen from its priority when it is published.

Acknowledged entries are deleted (``XACK`` + ``XDEL`` in one script), so a
stream holds exactly the waiting and in-flight messages; ``XLEN`` is the
queue depth. That is correct because each queue has exactly one consumer
group (work-queue semantics). A fan-out design with several groups per
stream would trim by the slowest group instead.
"""

import logging
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from redis.asyncio import Redis
from redis.exceptions import ResponseError

from core.redis import create_redis_client
from job_queue.config import QueueSettings
from job_queue.messages import PRIORITIES, Message, Priority, encode

logger = logging.getLogger(__name__)

# Bounded append: refuse when the queue is full, atomically (a separate XLEN
# then XADD would let concurrent producers overshoot the bound).
_PUBLISH = """
local limit = tonumber(ARGV[1])
if limit > 0 and redis.call('XLEN', KEYS[1]) >= limit then
  return false
end
return redis.call('XADD', KEYS[1], '*', unpack(ARGV, 2))
"""

# The same for a scheduled job, at most once per job: a marker key records the
# publication in the same atomic step. A scheduler that published a job and died
# before recording that in the database would otherwise publish it again.
_PUBLISH_ONCE = """
local published = redis.call('GET', KEYS[2])
if published then
  return published
end
local limit = tonumber(ARGV[1])
if limit > 0 and redis.call('XLEN', KEYS[1]) >= limit then
  return false
end
local id = redis.call('XADD', KEYS[1], '*', unpack(ARGV, 3))
redis.call('SET', KEYS[2], id, 'PX', ARGV[2])
return id
"""

# Acknowledge, and delete only if *this* call acknowledged it. A second ack of
# the same id (or one for a message another consumer has since claimed and
# acknowledged) returns 0 and deletes nothing.
_ACK = """
local acked = redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
if acked == 1 then
  redis.call('XDEL', KEYS[1], ARGV[2])
end
return acked
"""

# Move a malformed entry to the quarantine stream: copy, acknowledge, delete,
# all or nothing. Without atomicity a crash in between could lose the entry or
# leave it to poison the consumer again.
_QUARANTINE = """
local acked = redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
if acked == 0 then
  return 0
end
redis.call('XADD', KEYS[2], 'MAXLEN', '~', ARGV[3], '*', unpack(ARGV, 4))
redis.call('XDEL', KEYS[1], ARGV[2])
return 1
"""


# Schedule a retry: acknowledge and delete the delivered message and add its
# successor to the delayed set, all or nothing. Nothing is scheduled if the
# message is no longer ours to acknowledge. Due times use Redis's clock.
_RETRY_LATER = """
if redis.call('XACK', KEYS[1], ARGV[1], ARGV[2]) == 0 then
  return 0
end
redis.call('XDEL', KEYS[1], ARGV[2])
local now = redis.call('TIME')
local due = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000) + tonumber(ARGV[3])
redis.call('ZADD', KEYS[2], due, ARGV[4])
return 1
"""

# Move due messages from the delayed set into their priority lanes. Atomic, so
# any number of workers can run it at once without publishing a retry twice or
# losing one. The length limit doesn't apply: these jobs were already accepted.
# KEYS: delayed, high, normal, low. Members are "<priority>|<version>|<body>".
_PROMOTE = """
local now = redis.call('TIME')
local ms = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ms, 'LIMIT', 0, ARGV[1])
local lanes = {high = KEYS[2], normal = KEYS[3], low = KEYS[4]}
for _, member in ipairs(due) do
  local first = string.find(member, '|', 1, true)
  local second = string.find(member, '|', first + 1, true)
  local lane = lanes[string.sub(member, 1, first - 1)]
  redis.call('XADD', lane, '*', 'v', string.sub(member, first + 1, second - 1), 'body', string.sub(member, second + 1))
  redis.call('ZREM', KEYS[1], member)
end
return #due
"""


# Markers are deleted once the database agrees; this only limits forgotten ones.
_MARKER_TTL_MS = 7 * 86_400 * 1000


class QueueFull(Exception):
    def __init__(self, queue: str, limit: int) -> None:
        super().__init__(f"queue '{queue}' is full ({limit} messages)")
        self.queue = queue
        self.limit = limit


@dataclass(frozen=True, slots=True)
class Entry:
    """One stream entry as read from Redis. ``fields`` is None if it was deleted while pending."""

    stream_id: str
    fields: dict[bytes, bytes] | None
    priority: Priority = "normal"  # the lane it was read from


def _str(value: Any) -> str:
    return value.decode() if isinstance(value, bytes) else str(value)


def stream_id_parts(stream_id: str) -> tuple[int, int]:
    ms, _, seq = stream_id.partition("-")
    return int(ms), int(seq or 0)


def stream_id_time(stream_id: str) -> datetime:
    """Stream ids start with the Redis server's clock in milliseconds: the enqueue time."""
    return datetime.fromtimestamp(stream_id_parts(stream_id)[0] / 1000, UTC)


def _block(block_ms: int | None) -> int | None:
    """Redis treats ``BLOCK 0`` as "wait forever"; here 0 (or less) means "don't wait"."""
    return block_ms if block_ms is not None and block_ms > 0 else None


def create_queue_redis(settings: QueueSettings, *, blocking_reads: bool = False, max_connections: int = 20) -> Redis:
    """A client for queue traffic. Blocking reads need a socket timeout longer than the block."""
    timeout = settings.redis_socket_timeout_seconds
    if blocking_reads:
        timeout += settings.read_block_ms / 1000
    return create_redis_client(
        settings.redis_url,
        socket_timeout=timeout,
        connect_timeout=settings.redis_connect_timeout_seconds,
        max_connections=max_connections,
    )


class StreamBroker:
    def __init__(self, redis: Redis, settings: QueueSettings) -> None:
        self.redis = redis
        self.settings = settings
        self.group = settings.consumer_group
        self._publish = redis.register_script(_PUBLISH)
        self._publish_once = redis.register_script(_PUBLISH_ONCE)
        self._ack = redis.register_script(_ACK)
        self._quarantine = redis.register_script(_QUARANTINE)
        self._retry_later = redis.register_script(_RETRY_LATER)
        self._promote = redis.register_script(_PROMOTE)
        self._groups_ready: set[tuple[str, str]] = set()

    # --- Keys -----------------------------------------------------------------------------

    def stream_key(self, queue: str, priority: Priority = "normal") -> str:
        base = f"{self.settings.key_prefix}:{{{queue}}}"
        return base if priority == "normal" else f"{base}:{priority}"

    def malformed_key(self, queue: str) -> str:
        return f"{self.settings.key_prefix}:{{{queue}}}:malformed"

    def delayed_key(self, queue: str) -> str:
        return f"{self.settings.key_prefix}:{{{queue}}}:delayed"

    def marker_key(self, queue: str, message_id: str) -> str:
        return f"{self.settings.key_prefix}:{{{queue}}}:published:{message_id}"

    # --- Setup ----------------------------------------------------------------------------

    async def ensure_group(self, queue: str, priority: Priority = "normal") -> None:
        """Create the stream and its consumer group if missing (idempotent).

        The group starts at id 0, not ``$``: messages published before the
        group existed are still delivered rather than silently skipped.
        """
        if (queue, priority) in self._groups_ready:
            return
        try:
            await self.redis.xgroup_create(self.stream_key(queue, priority), self.group, id="0", mkstream=True)
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise
        self._groups_ready.add((queue, priority))

    async def ensure_groups(self, queue: str) -> None:
        for priority in PRIORITIES:
            await self.ensure_group(queue, priority)

    # --- Producing ------------------------------------------------------------------------

    async def publish(self, message: Message) -> str:
        """Append ``message`` to its queue's lane for its priority. Returns the stream id.

        Raises QueueFull or MessageTooLarge. The length limit applies per lane.
        """
        fields = encode(message, self.settings.max_message_bytes)
        await self.ensure_group(message.queue, message.priority)
        args: list[Any] = [self.settings.max_length]
        for name, value in fields.items():
            args += [name, value]
        stream_id = await self._publish(keys=[self.stream_key(message.queue, message.priority)], args=args)
        if stream_id is None:
            raise QueueFull(message.queue, self.settings.max_length)
        return _str(stream_id)

    async def publish_once(self, message: Message) -> str:
        """Like :meth:`publish`, but publishing the same message id again changes nothing."""
        fields = encode(message, self.settings.max_message_bytes)
        await self.ensure_group(message.queue, message.priority)
        args: list[Any] = [self.settings.max_length, _MARKER_TTL_MS]
        for name, value in fields.items():
            args += [name, value]
        keys = [self.stream_key(message.queue, message.priority), self.marker_key(message.queue, message.id)]
        stream_id = await self._publish_once(keys=keys, args=args)
        if stream_id is None:
            raise QueueFull(message.queue, self.settings.max_length)
        return _str(stream_id)

    async def forget_published(self, jobs: Iterable[tuple[str, str]]) -> None:
        """Delete the markers of (queue, message id) pairs whose publication is recorded."""
        async with self.redis.pipeline(transaction=False) as pipe:
            for queue, message_id in jobs:
                pipe.delete(self.marker_key(queue, message_id))
            await pipe.execute()

    # --- Consuming ------------------------------------------------------------------------

    def _entries(self, queue: str, reply: Any) -> list[Entry]:
        if not reply:
            return []
        by_key = {self.stream_key(queue, p): p for p in PRIORITIES}
        entries = []
        for stream, items in reply:
            priority = by_key.get(_str(stream), "normal")
            for stream_id, fields in items:
                entries.append(Entry(_str(stream_id), dict(fields) if fields else None, priority))
        # Highest priority first when one read returned several lanes.
        return sorted(entries, key=lambda e: PRIORITIES.index(e.priority))

    async def read_new(
        self, queue: str, consumer: str, *, count: int, block_ms: int | None, priority: Priority = "normal"
    ) -> list[Entry]:
        """Messages never delivered to anyone in the group, oldest first (``>``).

        Each returned message is now in this consumer's pending list until acknowledged.
        """
        reply = await self.redis.xreadgroup(
            self.group, consumer, {self.stream_key(queue, priority): ">"}, count=count, block=_block(block_ms)
        )
        return self._entries(queue, reply)

    async def read_new_any(
        self, queue: str, consumer: str, priorities: tuple[Priority, ...], *, count: int, block_ms: int | None
    ) -> list[Entry]:
        """Wait on several lanes at once; returns whatever arrives first (highest lane first)."""
        streams = {self.stream_key(queue, p): ">" for p in priorities}
        reply = await self.redis.xreadgroup(self.group, consumer, streams, count=count, block=_block(block_ms))
        return self._entries(queue, reply)

    async def read_own_pending(
        self, queue: str, consumer: str, *, count: int, after: str = "0", priority: Priority = "normal"
    ) -> list[Entry]:
        """Messages delivered to *this* consumer name but never acknowledged.

        Used at startup: a consumer that crashed and restarts under the same
        name picks up what it had been given. Taking over messages from a
        consumer that never comes back (XAUTOCLAIM) is Brick 15.
        """
        reply = await self.redis.xreadgroup(
            self.group, consumer, {self.stream_key(queue, priority): after}, count=count
        )
        return self._entries(queue, reply)

    async def ack(self, queue: str, stream_id: str, priority: Priority = "normal") -> bool:
        """Acknowledge and delete. False if it wasn't pending (already acknowledged)."""
        return bool(await self._ack(keys=[self.stream_key(queue, priority)], args=[self.group, stream_id]))

    async def retry_later(self, queue: str, entry: Entry, successor: Message, delay_seconds: float) -> bool:
        """Replace a delivered message with ``successor``, due after the delay.

        False if the message was no longer pending (nothing is scheduled then).
        """
        fields = encode(successor, self.settings.max_message_bytes + 64)  # the retry counter may add a few bytes
        member = f"{successor.priority}|{fields['v']}|{fields['body']}"
        keys = [self.stream_key(queue, entry.priority), self.delayed_key(queue)]
        delay_ms = max(round(delay_seconds * 1000), 0)
        return bool(await self._retry_later(keys=keys, args=[self.group, entry.stream_id, delay_ms, member]))

    async def promote_due(self, queue: str, limit: int = 100) -> int:
        """Queue the retries whose delay is over. Returns how many were moved."""
        keys = [self.delayed_key(queue), *(self.stream_key(queue, p) for p in PRIORITIES)]
        return int(await self._promote(keys=keys, args=[limit]))

    async def quarantine(self, queue: str, entry: Entry, *, reason: str, detail: str, consumer: str) -> bool:
        """Move a malformed entry to ``<queue>:malformed``. False if it wasn't pending."""
        record: dict[str, Any] = {
            "original_id": entry.stream_id,
            "reason": reason,
            "detail": detail[:500],
            "consumer": consumer,
            "quarantined_at": datetime.now(UTC).isoformat(),
        }
        for name, value in (entry.fields or {}).items():
            record[f"field:{_str(name)}"[:64]] = value  # keep the original bytes for inspection
        args: list[Any] = [self.group, entry.stream_id, self.settings.malformed_max_length]
        for name, value in record.items():
            args += [name, value]
        keys = [self.stream_key(queue, entry.priority), self.malformed_key(queue)]
        moved = await self._quarantine(keys=keys, args=args)
        return bool(moved)
