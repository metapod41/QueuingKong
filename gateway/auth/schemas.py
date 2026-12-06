"""HTTP request and response bodies for the auth endpoints."""

from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field, SecretStr, field_validator

from gateway.auth.models import ApiKeyRecord, Role, UserRecord

USERNAME_PATTERN = r"^[A-Za-z0-9_.-]{3,32}$"
# Length is the property that matters most for passwords (NIST SP 800-63B).
# The upper bound stops multi-megabyte "passwords" being fed to the hasher.
PASSWORD_MIN_LENGTH = 12
PASSWORD_MAX_LENGTH = 128


class Credentials(BaseModel):
    username: str = Field(min_length=1, max_length=64)
    # Login accepts any length up to the maximum: rules that applied when an
    # account was created may have changed since.
    password: SecretStr = Field(min_length=1, max_length=PASSWORD_MAX_LENGTH)


class NewPassword(BaseModel):
    username: str = Field(pattern=USERNAME_PATTERN)
    password: SecretStr = Field(min_length=PASSWORD_MIN_LENGTH, max_length=PASSWORD_MAX_LENGTH)

    @field_validator("password")
    @classmethod
    def _not_the_username(cls, value: SecretStr, info) -> SecretStr:
        username = info.data.get("username")
        if username and username.lower() in value.get_secret_value().lower():
            raise ValueError("password must not contain the username")
        return value


class RegisterRequest(NewPassword):
    pass


class AdminUserCreate(NewPassword):
    roles: list[Role] = Field(default_factory=lambda: [Role.USER], min_length=1)


class AdminUserUpdate(BaseModel):
    roles: list[Role] | None = Field(default=None, min_length=1)
    disabled: bool | None = None


class UserPublic(BaseModel):
    id: UUID
    username: str
    roles: list[Role]
    disabled: bool
    created_at: datetime

    @classmethod
    def from_record(cls, user: UserRecord) -> "UserPublic":
        return cls(
            id=user.id,
            username=user.username,
            roles=sorted(user.roles),
            disabled=user.disabled,
            created_at=user.created_at,
        )


class MeResponse(UserPublic):
    auth_method: Literal["jwt", "api_key"]
    effective_roles: list[Role]
    api_key_id: str | None = None


class TokenResponse(BaseModel):
    access_token: str
    token_type: Literal["bearer"] = "bearer"
    expires_in: int


class ApiKeyCreate(BaseModel):
    name: str = Field(min_length=1, max_length=64)
    roles: list[Role] | None = Field(
        default=None, min_length=1, description="Subset of your roles; defaults to all of them"
    )
    expires_in_days: int | None = Field(default=None, ge=1, le=365)


class ApiKeyInfo(BaseModel):
    key_id: str
    name: str
    roles: list[Role]
    created_at: datetime
    expires_at: datetime | None
    revoked_at: datetime | None
    last_used_at: datetime | None

    @classmethod
    def from_record(cls, key: ApiKeyRecord) -> "ApiKeyInfo":
        return cls(
            key_id=key.key_id,
            name=key.name,
            roles=sorted(key.roles),
            created_at=key.created_at,
            expires_at=key.expires_at,
            revoked_at=key.revoked_at,
            last_used_at=key.last_used_at,
        )


class ApiKeyCreated(ApiKeyInfo):
    api_key: str = Field(description="Shown once. Store it now; it cannot be retrieved again.")
