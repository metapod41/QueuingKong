"""In-memory storage for users and API keys.

This is the "lightweight storage" for Brick 3. PostgreSQL replaces it in
Brick 7 behind the same methods. Like the other in-memory repositories, every
method is synchronous and never awaits, so each call is atomic on the event
loop. Callers must not put an ``await`` between a uniqueness check and the
insert; ``create`` does both itself for that reason.
"""

from uuid import UUID

from gateway.auth.models import ApiKeyRecord, Role, UserRecord


class DuplicateUsernameError(Exception):
    pass


class InMemoryUserRepository:
    def __init__(self) -> None:
        self._by_id: dict[UUID, UserRecord] = {}
        self._by_username: dict[str, UUID] = {}

    def create(self, user: UserRecord) -> UserRecord:
        if user.username in self._by_username:
            raise DuplicateUsernameError(f"Username '{user.username}' is already taken")
        self._by_id[user.id] = user
        self._by_username[user.username] = user.id
        return user

    def get(self, user_id: UUID) -> UserRecord | None:
        return self._by_id.get(user_id)

    def get_by_username(self, username: str) -> UserRecord | None:
        user_id = self._by_username.get(username.lower())
        return self._by_id.get(user_id) if user_id else None

    def list(self) -> list[UserRecord]:
        return sorted(self._by_id.values(), key=lambda u: u.username)

    def count_active_admins(self) -> int:
        return sum(1 for u in self._by_id.values() if Role.ADMIN in u.roles and not u.disabled)


class InMemoryApiKeyRepository:
    def __init__(self) -> None:
        self._keys: dict[str, ApiKeyRecord] = {}

    def add(self, key: ApiKeyRecord) -> ApiKeyRecord:
        if key.key_id in self._keys:  # 48 random bits: practically never, but never overwrite
            raise ValueError("key id collision")
        self._keys[key.key_id] = key
        return key

    def get(self, key_id: str) -> ApiKeyRecord | None:
        return self._keys.get(key_id)

    def list_for_owner(self, owner_id: UUID) -> list[ApiKeyRecord]:
        return sorted((k for k in self._keys.values() if k.owner_id == owner_id), key=lambda k: k.created_at)
