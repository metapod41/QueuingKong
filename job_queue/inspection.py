"""Read-only views of a queue: depth, lag, consumers, pending messages, quarantine.

Everything here is computed from Redis's own bookkeeping (``XLEN``,
``XINFO GROUPS``, ``XINFO CONSUMERS``, ``XPENDING``, ``XRANGE``), so it is
exact and needs no extra writes on the hot path.
"""

from datetime import UTC, datetime
from typing import Any

from pydantic import BaseModel
from redis.exceptions import ResponseError

from core.redaction import redact_text
from job_queue.broker import Entry, StreamBroker, _str, stream_id_parts, stream_id_time
from job_queue.messages import MalformedMessage, Message, Priority, decode

RAW_PREVIEW_CHARS = 1000


class ConsumerInfo(BaseModel):
    name: str
    pending: int  # delivered to it, not yet acknowledged
    idle_ms: int  # since its last read or acknowledgement


class QueueStats(BaseModel):
    queue: str
    priority: str  # the lane (high, normal, low)
    length: int  # waiting + in flight (acknowledged messages are deleted)
    waiting: int  # not yet delivered to any consumer
    pending: int  # delivered, not yet acknowledged
    consumers: list[ConsumerInfo]
    oldest_waiting_age_seconds: float | None  # how far behind the consumers are
    oldest_pending_idle_ms: int | None  # longest-running (or stuck) delivery
    malformed: int  # quarantined entries kept
    delayed: int  # retries waiting for their time (whole queue, all priorities)
    max_length: int  # 0 = unbounded


class PendingMessage(BaseModel):
    stream_id: str
    consumer: str
    idle_ms: int
    deliveries: int  # how many times it has been delivered


class QueuedMessage(BaseModel):
    stream_id: str
    enqueued_at: datetime
    state: str  # "waiting" or "pending"
    message: Message | None  # None when it can't be decoded
    malformed_reason: str | None = None


class DelayedMessage(BaseModel):
    due_at: datetime  # Redis's clock
    priority: str
    message: Message


class MalformedEntry(BaseModel):
    stream_id: str
    original_id: str
    reason: str
    detail: str
    consumer: str
    quarantined_at: str
    raw: dict[str, str]  # the original fields, truncated and with credentials masked


def _later(stream_id: str, last_delivered: str) -> bool:
    return stream_id_parts(stream_id) > stream_id_parts(last_delivered)


class QueueInspector:
    def __init__(self, broker: StreamBroker) -> None:
        self.broker = broker
        self.redis = broker.redis

    async def _group(self, queue: str, priority: Priority = "normal") -> dict[str, Any] | None:
        try:
            groups = await self.redis.xinfo_groups(self.broker.stream_key(queue, priority))
        except ResponseError:  # no such stream yet
            return None
        for group in groups:
            if _str(group.get("name")) == self.broker.group:
                return group
        return None

    async def stats(self, queue: str, priority: Priority = "normal") -> QueueStats:
        key = self.broker.stream_key(queue, priority)
        length = await self.redis.xlen(key)
        malformed = await self.redis.xlen(self.broker.malformed_key(queue))
        delayed = await self.redis.zcard(self.broker.delayed_key(queue))
        group = await self._group(queue, priority)
        pending, consumers, oldest_waiting, oldest_idle = 0, [], None, None
        if group is not None:
            pending = int(group.get("pending") or 0)
            last_delivered = _str(group.get("last-delivered-id") or "0-0")
            ms, seq = stream_id_parts(last_delivered)
            # First entry after the last delivered one = the oldest message nobody has started.
            first_waiting = await self.redis.xrange(key, min=f"{ms}-{seq + 1}", count=1)
            if first_waiting:
                age = datetime.now(UTC) - stream_id_time(_str(first_waiting[0][0]))
                oldest_waiting = round(max(age.total_seconds(), 0.0), 3)
            for consumer in await self.redis.xinfo_consumers(key, self.broker.group):
                consumers.append(ConsumerInfo(
                    name=_str(consumer["name"]), pending=int(consumer.get("pending") or 0),
                    idle_ms=int(consumer.get("idle") or 0),
                ))
            if pending:
                oldest = await self.redis.xpending_range(key, self.broker.group, min="-", max="+", count=pending)
                oldest_idle = max(int(p["time_since_delivered"]) for p in oldest) if oldest else None
        return QueueStats(
            queue=queue, priority=priority, length=length, waiting=max(length - pending, 0), pending=pending, consumers=consumers,
            oldest_waiting_age_seconds=oldest_waiting, oldest_pending_idle_ms=oldest_idle, malformed=malformed, delayed=delayed,
            max_length=self.broker.settings.max_length,
        )

    async def pending(self, queue: str, count: int = 50, priority: Priority = "normal") -> list[PendingMessage]:
        if await self._group(queue, priority) is None:
            return []
        rows = await self.redis.xpending_range(
            self.broker.stream_key(queue, priority), self.broker.group, min="-", max="+", count=count
        )
        return [
            PendingMessage(
                stream_id=_str(r["message_id"]), consumer=_str(r["consumer"]),
                idle_ms=int(r["time_since_delivered"]), deliveries=int(r["times_delivered"]),
            )
            for r in rows
        ]

    async def peek(self, queue: str, count: int = 20, priority: Priority = "normal") -> list[QueuedMessage]:
        """The oldest messages in one lane (waiting or in flight), without consuming them."""
        group = await self._group(queue, priority)
        last_delivered = _str(group.get("last-delivered-id") or "0-0") if group else "0-0"
        rows = await self.redis.xrange(self.broker.stream_key(queue, priority), count=count)
        result = []
        for stream_id, fields in rows:
            entry = Entry(_str(stream_id), dict(fields) if fields else None, priority)
            message, reason = None, None
            try:
                message = decode(entry.fields, self.broker.settings.max_message_bytes)
            except MalformedMessage as exc:
                reason = exc.reason
            result.append(QueuedMessage(
                stream_id=entry.stream_id, enqueued_at=stream_id_time(entry.stream_id),
                state="waiting" if _later(entry.stream_id, last_delivered) else "pending",
                message=message, malformed_reason=reason,
            ))
        return result

    async def delayed(self, queue: str, count: int = 20) -> list[DelayedMessage]:
        """Messages waiting to be retried, soonest first."""
        rows = await self.redis.zrange(self.broker.delayed_key(queue), 0, count - 1, withscores=True)
        result = []
        for member, due_ms in rows:
            priority, _version, body = _str(member).split("|", 2)
            result.append(DelayedMessage(
                due_at=datetime.fromtimestamp(due_ms / 1000, UTC), priority=priority,
                message=Message.model_validate_json(body),
            ))
        return result

    async def malformed(self, queue: str, count: int = 20) -> list[MalformedEntry]:
        """Quarantined entries, newest first."""
        rows = await self.redis.xrevrange(self.broker.malformed_key(queue), count=count)
        result = []
        for stream_id, fields in rows:
            values = {_str(k): v for k, v in fields.items()}
            raw = {
                name.removeprefix("field:"): redact_text(_preview(value))
                for name, value in values.items() if name.startswith("field:")
            }
            result.append(MalformedEntry(
                stream_id=_str(stream_id), original_id=_str(values.get("original_id", b"")),
                reason=_str(values.get("reason", b"")), detail=_str(values.get("detail", b"")),
                consumer=_str(values.get("consumer", b"")), quarantined_at=_str(values.get("quarantined_at", b"")),
                raw=raw,
            ))
        return result


def _preview(value: bytes | str) -> str:
    text = value.decode("utf-8", errors="replace") if isinstance(value, bytes) else value
    return text if len(text) <= RAW_PREVIEW_CHARS else text[:RAW_PREVIEW_CHARS] + "...(truncated)"
