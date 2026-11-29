"""In-memory user storage.

This is a stand-in so the service has real behaviour to route to. It lives
only as long as the process. Persistent storage arrives in Brick 7.

No lock is needed: all request handlers run on one asyncio event loop and
none of these methods await, so each call runs to completion uninterrupted.
"""

from datetime import UTC, datetime
from itertools import count

from services.user_service.schemas import User, UserCreate


class DuplicateUserError(Exception):
    """Raised when a username or email is already registered."""


class InMemoryUserRepository:
    def __init__(self) -> None:
        self._users: dict[int, User] = {}
        self._ids = count(1)

    def create(self, data: UserCreate) -> User:
        username, email = data.username.lower(), data.email.lower()
        for existing in self._users.values():
            if existing.username.lower() == username:
                raise DuplicateUserError(f"Username '{data.username}' is already taken")
            if existing.email.lower() == email:
                raise DuplicateUserError(f"Email '{data.email}' is already registered")

        user = User(id=next(self._ids), created_at=datetime.now(UTC), **data.model_dump())
        self._users[user.id] = user
        return user

    def get(self, user_id: int) -> User | None:
        return self._users.get(user_id)

    def list(self, *, limit: int, offset: int) -> list[User]:
        return list(self._users.values())[offset : offset + limit]


def seed_demo_users(repository: InMemoryUserRepository) -> None:
    repository.create(UserCreate(username="alice", email="alice@example.com", full_name="Alice Johnson"))
    repository.create(UserCreate(username="bob", email="bob@example.com", full_name="Bob Smith"))
