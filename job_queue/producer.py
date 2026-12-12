"""Submitting messages: queue policy on top of the broker.

The broker can write to any stream; the producer only to the queues listed
in ``QUEUE_QUEUES``. Letting callers name arbitrary queues would let anyone
create unbounded numbers of Redis keys.
"""

from dataclasses import dataclass
from typing import Any

from core.request_context import current_correlation_id
from job_queue.broker import StreamBroker
from job_queue.messages import Message


class UnknownQueue(Exception):
    def __init__(self, queue: str) -> None:
        super().__init__(f"unknown queue '{queue}'")
        self.queue = queue


@dataclass(frozen=True, slots=True)
class Submitted:
    message: Message
    stream_id: str


class QueueProducer:
    def __init__(self, broker: StreamBroker) -> None:
        self.broker = broker

    @property
    def queues(self) -> list[str]:
        return list(self.broker.settings.queues)

    async def submit(
        self,
        queue: str,
        task: str,
        payload: dict[str, Any] | None = None,
        *,
        submitted_by: str | None = None,
        correlation_id: str | None = None,
    ) -> Submitted:
        """Validate and enqueue. Raises UnknownQueue, QueueFull, MessageTooLarge or a Redis error."""
        if queue not in self.broker.settings.queues:
            raise UnknownQueue(queue)
        message = Message.new(
            task, payload, queue=queue, submitted_by=submitted_by,
            # The job carries the submitting request's correlation id, so its
            # processing logs can be found together with that request's.
            correlation_id=correlation_id or current_correlation_id(),
        )
        stream_id = await self.broker.publish(message)
        return Submitted(message, stream_id)
