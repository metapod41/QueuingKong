"""User and API-key storage: interfaces and the in-memory implementation.

Two implementations satisfy the same async interfaces:

* ``InMemoryUserRepository`` / ``InMemoryApiKeyRepository`` (this module):
  development without a database, and fast tests.
* ``SqlUserRepository`` / ``SqlApiKeyRepository`` (``sql_repository.py``):
  PostgreSQL, for anything real.

The in-memory versions deliberately behave like a database: they store and
return *copies*, so changing a returned record changes nothing until it is
saved through the repository. Code that forgets to persist a change fails in
tests here exactly as it would against PostgreSQL.
"""

from dataclasses import replace
from datetime import datetime
from typing import Protocol
from uuid import UUID

from gateway.auth.models import ApiKeyRecord, Role, UserRecord


class DuplicateUsernameError(Exception):
    pass


class UserNotFoundError(Exception):
    pass


class LastAdminError(Exception):
    """The change would leave no active admin."""


class UserRepository(Protocol):
    async def create(self, user: UserRecord) -> UserRecord: ...
    async def get(self, user_id: UUID) -> UserRecord | None: ...
    async def get_by_username(self, username: str) -> UserRecord | None: ...
    async def list(self) -> list[UserRecord]: ...
    async def update(
        self, username: str, *, roles: frozenset[Role] | None, disabled: bool | None
    ) -> UserRecord:
        """Apply changes atomically; raise LastAdminError if no active admin would remain."""
        ...


class ApiKeyRepository(Protocol):
    async def add(self, key: ApiKeyRecord) -> ApiKeyRecord: ...
    async def get(self, key_id: str) -> ApiKeyRecord | None: ...
    async def list_for_owner(self, owner_id: UUID) -> list[ApiKeyRecord]: ...
    async def revoke(self, key_id: str, at: datetime) -> ApiKeyRecord | None:
        """Set revoked_at if not already revoked (idempotent); None if unknown."""
        ...
    async def touch(self, key_id: str, at: datetime) -> None:
        """Record use (last_used_at)."""
        ...


def _would_lose_admin(user: UserRecord, roles: frozenset[Role], disabled: bool) -> bool:
    was_admin = Role.ADMIN in user.roles and not user.disabled
    return was_admin and (Role.ADMIN not in roles or disabled)


class InMemoryUserRepository:
    """Methods never await internally, so each one is atomic on the event loop."""

    def __init__(self) -> None:
        self._by_id: dict[UUID, UserRecord] = {}
        self._by_username: dict[str, UUID] = {}

    async def create(self, user: UserRecord) -> UserRecord:
        if user.username in self._by_username:
            raise DuplicateUsernameError(f"Username '{user.username}' is already taken")
        self._by_id[user.id] = replace(user)
        self._by_username[user.username] = user.id
        return replace(user)

    async def get(self, user_id: UUID) -> UserRecord | None:
        user = self._by_id.get(user_id)
        return replace(user) if user else None

    async def get_by_username(self, username: str) -> UserRecord | None:
        user_id = self._by_username.get(username.lower())
        return await self.get(user_id) if user_id else None

    async def list(self) -> list[UserRecord]:
        return [replace(u) for u in sorted(self._by_id.values(), key=lambda u: u.username)]

    async def update(self, username: str, *, roles: frozenset[Role] | None, disabled: bool | None) -> UserRecord:
        user_id = self._by_username.get(username.lower())
        if user_id is None:
            raise UserNotFoundError(username)
        user = self._by_id[user_id]
        new_roles = roles if roles is not None else user.roles
        new_disabled = disabled if disabled is not None else user.disabled
        if _would_lose_admin(user, new_roles, new_disabled):
            active_admins = sum(1 for u in self._by_id.values() if Role.ADMIN in u.roles and not u.disabled)
            if active_admins <= 1:
                raise LastAdminError(username)
        user.roles, user.disabled = new_roles, new_disabled
        return replace(user)


class InMemoryApiKeyRepository:
    def __init__(self) -> None:
        self._keys: dict[str, ApiKeyRecord] = {}

    async def add(self, key: ApiKeyRecord) -> ApiKeyRecord:
        if key.key_id in self._keys:  # 48 random bits: practically never, but never overwrite
            raise ValueError("key id collision")
        self._keys[key.key_id] = replace(key)
        return replace(key)

    async def get(self, key_id: str) -> ApiKeyRecord | None:
        key = self._keys.get(key_id)
        return replace(key) if key else None

    async def list_for_owner(self, owner_id: UUID) -> list[ApiKeyRecord]:
        owned = (k for k in self._keys.values() if k.owner_id == owner_id)
        return [replace(k) for k in sorted(owned, key=lambda k: k.created_at)]

    async def revoke(self, key_id: str, at: datetime) -> ApiKeyRecord | None:
        key = self._keys.get(key_id)
        if key is None:
            return None
        if key.revoked_at is None:
            key.revoked_at = at
        return replace(key)

    async def touch(self, key_id: str, at: datetime) -> None:
        if key := self._keys.get(key_id):
            key.last_used_at = at
