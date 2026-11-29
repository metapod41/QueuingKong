"""In-memory notification storage.

Notifications use UUIDs rather than sequential integers: they are created at
high volume and, once the job queue exists, by many producers at once, where
a shared counter would need coordination.
"""

from datetime import UTC, datetime
from uuid import UUID, uuid4

from services.notification_service.schemas import Channel, Notification, NotificationCreate


class InMemoryNotificationRepository:
    def __init__(self) -> None:
        self._notifications: dict[UUID, Notification] = {}

    def create(self, data: NotificationCreate) -> Notification:
        notification = Notification(
            id=uuid4(),
            status="accepted",
            created_at=datetime.now(UTC),
            **data.model_dump(),
        )
        self._notifications[notification.id] = notification
        return notification

    def get(self, notification_id: UUID) -> Notification | None:
        return self._notifications.get(notification_id)

    def list(self, *, limit: int, offset: int, channel: Channel | None = None) -> list[Notification]:
        notifications = list(self._notifications.values())
        if channel is not None:
            notifications = [n for n in notifications if n.channel == channel]
        return notifications[offset : offset + limit]
