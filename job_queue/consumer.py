"""A basic queue consumer: read, decode, handle, acknowledge.

Processing is sequential, one message at a time, so a single consumer
handles each lane of its queue in strict FIFO order.

Priority lanes (Brick 11): before each batch, the consumer checks the lanes
without waiting, in the order its ``LaneScheduler`` gives; only when all are
empty does it block on all of them at once. With the ``strict`` policy that
order is always high, normal, low, so a steady stream of high-priority work
starves the low lane. The default ``weighted`` policy (Brick 14) gives each
lane with waiting messages a share of the work in proportion to its weight.
Several consumers in the same group
share the queue (each message goes to one of them), at the cost of global
ordering. Concurrent execution and worker fleets are Brick 12.

Outcomes per message:

* **Handled**: acknowledged (and deleted). Only now is the message done.
* **Handler raised ``RetryLater``**: replaced by a delayed copy (Brick 13).
* **Handler raised anything else**: *not* acknowledged. It stays in this
  consumer's pending list with its delivery count, and is delivered again when
  this consumer restarts. (Failed jobs don't end up here: the runner records
  them and retries or dead-letters the job. This is for trouble recording an
  outcome.) Reclaiming messages from consumers that never return is Brick 15.
* **Malformed**: moved to the quarantine stream at once. Retrying a message
  that can never be decoded would only fail forever (a poison message).
* **Cancelled** (shutdown mid-task): not acknowledged; delivered again later.

That is at-least-once delivery: a crash after the handler finished but
before the acknowledgement means the message runs again. Handlers must
therefore be idempotent (Brick 15 adds idempotency keys).
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass

from redis.exceptions import RedisError

from core.request_context import bind_request_context, new_request_id
from job_queue.broker import Entry, StreamBroker
from job_queue.messages import PRIORITIES, MalformedMessage, Message, Priority, decode

logger = logging.getLogger(__name__)

Handler = Callable[[Message], Awaitable[None]]


class RejectMessage(Exception):
    """Raised by a handler for a message that decodes but can never be processed.

    The consumer quarantines it like a malformed message (for example a job
    message whose job record doesn't exist).
    """

    def __init__(self, reason: str, detail: str = "") -> None:
        super().__init__(f"{reason}: {detail}" if detail else reason)
        self.reason = reason
        self.detail = detail


class RetryLater(Exception):
    """Raised by a handler that wants the message delivered again after a delay.

    ``successor`` is the message to schedule (normally the same one with its
    retry counter increased).
    """

    def __init__(self, successor: Message, delay_seconds: float) -> None:
        super().__init__(f"retry in {delay_seconds:.1f}s")
        self.successor = successor
        self.delay_seconds = delay_seconds


class LaneScheduler:
    """Decides which priority lane to try first (stride scheduling).

    Each lane has a position that advances by ``1 / weight`` for every message
    taken from it; the lane that is furthest behind goes first. With weights
    8, 3 and 1 and all lanes busy, every 12 messages are 8 high, 3 normal and
    1 low, whatever the batch sizes. A share nobody uses goes to the others: an empty
    lane is skipped at once, and can't save up its turns for later.
    """

    def __init__(self, priorities: tuple[Priority, ...], weights: dict[Priority, int] | None) -> None:
        self.priorities = priorities
        self.weights = weights  # None: strict priority
        self._position = {p: 1 / weights[p] for p in priorities} if weights else {}

    def order(self) -> list[Priority]:
        if self.weights is None:
            return list(self.priorities)
        return sorted(self.priorities, key=lambda p: (self._position[p], self.priorities.index(p)))

    def served(self, priority: Priority, count: int, empty: Iterable[Priority] = ()) -> None:
        if self.weights is None:
            return
        for lane in empty:  # they had their turn: catch up with the lane that used it
            self._position[lane] = max(self._position[lane], self._position[priority])
        self._position[priority] += count / self.weights[priority]


@dataclass
class ConsumerStats:
    processed: int = 0
    failed: int = 0
    malformed: int = 0
    retried: int = 0  # scheduled for a later attempt
    recovered: int = 0  # pending messages re-read at startup


class QueueConsumer:
    def __init__(
        self,
        broker: StreamBroker,
        queue: str,
        name: str,
        handler: Handler,
        *,
        count: int | None = None,
        block_ms: int | None = None,
        error_backoff: float = 1.0,
        priorities: tuple[Priority, ...] = ("normal",),
    ) -> None:
        self.broker = broker
        self.queue = queue
        self.name = name
        self.handler = handler
        self.count = count or broker.settings.read_count
        self.block_ms = block_ms if block_ms is not None else broker.settings.read_block_ms
        self.error_backoff = error_backoff
        # Highest first, whatever order they were given in.
        self.priorities = tuple(p for p in PRIORITIES if p in priorities)
        if not self.priorities:
            raise ValueError("at least one priority lane is required")
        settings = broker.settings
        self.lanes = LaneScheduler(
            self.priorities, settings.priority_weights if settings.priority_policy == "weighted" else None
        )
        self.stats = ConsumerStats()

    async def start(self) -> None:
        for priority in self.priorities:
            await self.broker.ensure_group(self.queue, priority)

    async def recover_pending(self) -> int:
        """Process messages this consumer name received before but never acknowledged."""
        handled = 0
        for priority in self.priorities:
            after = "0"
            while True:
                entries = await self.broker.read_own_pending(
                    self.queue, self.name, count=self.count, after=after, priority=priority
                )
                if not entries:
                    break
                for entry in entries:
                    await self.process(entry)
                    handled += 1
                after = entries[-1].stream_id  # failed ones stay pending; don't loop on them
                self.stats.recovered += len(entries)
        return handled

    async def fetch(self, count: int | None = None, block_ms: int | None = None) -> list[Entry]:
        """Claim up to ``count`` new messages for this consumer (waiting up to ``block_ms``).

        Takes from the first non-empty lane in the order of the priority
        policy, without waiting; if all are empty, blocks on all of them
        together (and takes one message). Every returned entry is now pending for this
        consumer and must be processed.
        """
        count = count or self.count
        block = self.block_ms if block_ms is None else block_ms
        if len(self.priorities) == 1:
            return await self.broker.read_new(
                self.queue, self.name, count=count, block_ms=block, priority=self.priorities[0]
            )
        empty: list[Priority] = []
        for priority in self.lanes.order():
            entries = await self.broker.read_new(self.queue, self.name, count=count, block_ms=None, priority=priority)
            if entries:
                self.lanes.served(priority, len(entries), empty)
                return entries
            empty.append(priority)
        entries = await self.broker.read_new_any(self.queue, self.name, self.priorities, count=1, block_ms=block)
        for entry in entries:
            self.lanes.served(entry.priority, 1)
        return entries

    async def poll_once(self, block_ms: int | None = None) -> int:
        """Fetch new messages and process them one after another. Returns how many."""
        entries = await self.fetch(block_ms=block_ms)
        for entry in entries:
            await self.process(entry)
        return len(entries)

    async def run(self, stop: asyncio.Event | None = None) -> None:
        """Consume until ``stop`` is set (or the task is cancelled)."""
        stop = stop or asyncio.Event()
        await self.start()
        recovered = await self.recover_pending()
        if recovered:
            logger.info("Recovered %d pending message(s) on '%s'", recovered, self.queue)
        logger.info("Consumer '%s' reading queue '%s'", self.name, self.queue)
        while not stop.is_set():
            try:
                await self.poll_once()
            except (RedisError, OSError) as exc:
                # A Redis blip must not kill the consumer; back off and retry.
                logger.warning("Queue read failed (%s); retrying in %.1fs", type(exc).__name__, self.error_backoff)
                await asyncio.sleep(self.error_backoff)

    async def process(self, entry: Entry) -> None:
        """Decode, handle and acknowledge (or quarantine) one entry."""
        if entry.fields is None:
            # Deleted while pending (e.g. by an operator): nothing to run; clear it.
            await self.broker.ack(self.queue, entry.stream_id, entry.priority)
            return
        try:
            message = decode(entry.fields, self.broker.settings.max_message_bytes)
        except MalformedMessage as exc:
            await self.broker.quarantine(
                self.queue, entry, reason=exc.reason, detail=exc.detail, consumer=self.name
            )
            self.stats.malformed += 1
            logger.warning("Quarantined malformed message %s on '%s': %s", entry.stream_id, self.queue, exc.reason)
            return

        # Each message is handled like a request: its own request id, and the
        # correlation id of the request that created it, on every log line.
        with bind_request_context(new_request_id(), message.correlation_id or message.id):
            try:
                await self.handler(message)
            except RejectMessage as exc:
                await self.broker.quarantine(
                    self.queue, entry, reason=exc.reason, detail=exc.detail, consumer=self.name
                )
                self.stats.malformed += 1
                logger.warning("Quarantined message %s on '%s': %s", entry.stream_id, self.queue, exc.reason)
                return
            except RetryLater as exc:
                await self.broker.retry_later(self.queue, entry, exc.successor, exc.delay_seconds)
                self.stats.retried += 1
                return
            except Exception:
                self.stats.failed += 1
                logger.exception(
                    "Task '%s' failed for message %s; left pending for redelivery", message.task, message.id
                )
                return
            await self.broker.ack(self.queue, entry.stream_id, entry.priority)
            self.stats.processed += 1
            logger.info("Processed '%s' (message %s, stream id %s)", message.task, message.id, entry.stream_id)
