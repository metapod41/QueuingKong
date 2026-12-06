"""Domain objects for identity and access.

These are the internal records the auth service works with. The JSON shapes
exposed over HTTP live in ``schemas.py``, so secrets such as password hashes
can never be serialised by accident.
"""

from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from typing import Literal
from uuid import UUID


class Role(StrEnum):
    ADMIN = "admin"
    USER = "user"


# Role hierarchy: holding a role grants every role it implies. An admin can do
# anything a user can, so route policies never have to list both.
ROLE_IMPLIES: dict[Role, frozenset[Role]] = {
    Role.ADMIN: frozenset({Role.ADMIN, Role.USER}),
    Role.USER: frozenset({Role.USER}),
}


def expand_roles(roles: frozenset[Role]) -> frozenset[Role]:
    return frozenset().union(*(ROLE_IMPLIES[role] for role in roles)) if roles else frozenset()


@dataclass(slots=True)
class UserRecord:
    id: UUID
    username: str  # canonical lowercase form; uniqueness is case-insensitive
    password_hash: str
    roles: frozenset[Role]
    created_at: datetime
    disabled: bool = False


@dataclass(slots=True)
class ApiKeyRecord:
    key_id: str  # public identifier, safe to log and display
    secret_hash: str  # SHA-256 of the secret part; the secret itself is never stored
    owner_id: UUID
    name: str
    roles: frozenset[Role]  # upper bound; effective roles also depend on the owner's current roles
    created_at: datetime
    expires_at: datetime | None = None
    revoked_at: datetime | None = None
    last_used_at: datetime | None = None

    def is_active(self, now: datetime) -> bool:
        if self.revoked_at is not None:
            return False
        return self.expires_at is None or now < self.expires_at


AuthMethod = Literal["jwt", "api_key"]


@dataclass(frozen=True, slots=True)
class Principal:
    """The authenticated caller of one request."""

    user_id: UUID
    username: str
    roles: frozenset[Role]  # already expanded through the role hierarchy
    auth_method: AuthMethod
    api_key_id: str | None = None
    token_id: str | None = None  # the JWT's jti, for audit logs

    def has_any_role(self, required: frozenset[Role]) -> bool:
        return bool(self.roles & required)


def utc_now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True, slots=True)
class IssuedToken:
    access_token: str
    expires_in: int  # seconds
    token_id: str = field(repr=False)
