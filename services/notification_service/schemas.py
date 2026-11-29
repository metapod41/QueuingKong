from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field

Channel = Literal["email", "sms", "push"]
# "accepted" is the only status in Brick 1. Once the job queue exists, a worker
# will deliver notifications and move them through further states.
NotificationStatus = Literal["accepted"]


class NotificationCreate(BaseModel):
    recipient: str = Field(min_length=1, max_length=254)
    channel: Channel
    subject: str | None = Field(default=None, max_length=200)
    message: str = Field(min_length=1, max_length=5000)


class Notification(BaseModel):
    id: UUID
    recipient: str
    channel: Channel
    subject: str | None
    message: str
    status: NotificationStatus
    created_at: datetime
