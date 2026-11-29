from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status

from services.notification_service.repository import InMemoryNotificationRepository
from services.notification_service.schemas import Channel, Notification, NotificationCreate

router = APIRouter(prefix="/notifications", tags=["notifications"])


def get_repository(request: Request) -> InMemoryNotificationRepository:
    return request.app.state.notification_repository


Repository = Annotated[InMemoryNotificationRepository, Depends(get_repository)]


@router.get("", response_model=list[Notification])
async def list_notifications(
    repository: Repository,
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
    channel: Channel | None = None,
) -> list[Notification]:
    return repository.list(limit=limit, offset=offset, channel=channel)


@router.get("/{notification_id}", response_model=Notification)
async def get_notification(notification_id: UUID, repository: Repository) -> Notification:
    notification = repository.get(notification_id)
    if notification is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"Notification {notification_id} not found")
    return notification


# 202 Accepted rather than 201 Created: the notification is recorded, but
# delivery is not something this request completes.
@router.post("", response_model=Notification, status_code=status.HTTP_202_ACCEPTED)
async def create_notification(data: NotificationCreate, repository: Repository) -> Notification:
    return repository.create(data)
