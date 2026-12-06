"""Authentication and account-management logic, independent of HTTP."""

import logging
from datetime import timedelta
from uuid import UUID, uuid4

from gateway.auth.api_keys import generate_api_key, hash_secret, parse_api_key, secret_matches
from gateway.auth.errors import (
    AccountConflictError,
    AuthenticationError,
    AuthResourceNotFoundError,
    PermissionDeniedError,
)
from gateway.auth.models import ApiKeyRecord, IssuedToken, Principal, Role, UserRecord, expand_roles, utc_now
from gateway.auth.passwords import PasswordService
from gateway.auth.repository import DuplicateUsernameError, InMemoryApiKeyRepository, InMemoryUserRepository
from gateway.auth.tokens import InvalidTokenError, TokenService

logger = logging.getLogger(__name__)

INVALID_CREDENTIALS = "Invalid or expired credentials"
INCORRECT_LOGIN = "Incorrect username or password"
# Compared against when a key id is unknown, so unknown and wrong keys cost the same.
_DUMMY_SECRET_HASH = hash_secret("dummy-secret-for-timing-equalisation")


class AuthService:
    def __init__(
        self,
        users: InMemoryUserRepository,
        api_keys: InMemoryApiKeyRepository,
        passwords: PasswordService,
        tokens: TokenService,
        *,
        allow_self_registration: bool,
    ) -> None:
        self.users = users
        self.api_keys = api_keys
        self.passwords = passwords
        self.tokens = tokens
        self.allow_self_registration = allow_self_registration

    # --- Accounts -------------------------------------------------------------

    async def create_user(self, username: str, password: str, roles: frozenset[Role]) -> UserRecord:
        # Hash first: the uniqueness check and the insert must not have an
        # await between them, or two concurrent sign-ups for the same name
        # could both pass the check.
        password_hash = await self.passwords.hash(password)
        user = UserRecord(
            id=uuid4(),
            username=username.lower(),
            password_hash=password_hash,
            roles=roles,
            created_at=utc_now(),
        )
        try:
            return self.users.create(user)
        except DuplicateUsernameError as exc:
            raise AccountConflictError(f"Username '{user.username}' is already taken") from exc

    async def register(self, username: str, password: str) -> UserRecord:
        if not self.allow_self_registration:
            raise PermissionDeniedError("Self-registration is disabled")
        return await self.create_user(username, password, frozenset({Role.USER}))

    async def ensure_bootstrap_admin(self, username: str, password: str) -> None:
        """Create the first admin from configuration; never modify an existing account."""
        if self.users.get_by_username(username) is not None:
            logger.info("Bootstrap admin '%s' already exists; leaving it unchanged", username.lower())
            return
        await self.create_user(username, password, frozenset({Role.ADMIN}))
        logger.info("Created bootstrap admin '%s'", username.lower())

    def update_user(
        self, username: str, *, roles: frozenset[Role] | None = None, disabled: bool | None = None
    ) -> UserRecord:
        user = self.users.get_by_username(username)
        if user is None:
            raise AuthResourceNotFoundError(f"User '{username.lower()}' not found")

        new_roles = roles if roles is not None else user.roles
        new_disabled = disabled if disabled is not None else user.disabled
        loses_admin = Role.ADMIN in user.roles and not user.disabled and (Role.ADMIN not in new_roles or new_disabled)
        if loses_admin and self.users.count_active_admins() == 1:
            # Without at least one admin nobody could ever manage accounts again.
            raise AccountConflictError("Cannot remove or disable the last active admin")

        user.roles, user.disabled = new_roles, new_disabled
        return user

    # --- Login and authentication -----------------------------------------------

    async def login(self, username: str, password: str) -> IssuedToken:
        user = self.users.get_by_username(username)
        valid = await self.passwords.verify(password, user.password_hash if user else None)
        if user is None or not valid:
            # !r escapes newlines, so a crafted username cannot forge log lines.
            raise AuthenticationError(INCORRECT_LOGIN, f"failed login for {username.lower()[:64]!r}")
        if user.disabled:
            raise AuthenticationError(INCORRECT_LOGIN, f"login attempt by disabled user '{user.username}'")
        return self.tokens.issue(user)

    def authenticate_token(self, token: str) -> Principal:
        try:
            claims = self.tokens.verify(token)
            user_id = UUID(claims["sub"])
        except (InvalidTokenError, ValueError) as exc:
            raise AuthenticationError(INVALID_CREDENTIALS, f"rejected bearer token ({exc})") from exc

        # Looking the user up on every request makes JWTs slightly less
        # "stateless", but disabling an account or changing roles then takes
        # effect immediately instead of when the token expires.
        user = self.users.get(user_id)
        if user is None or user.disabled:
            raise AuthenticationError(INVALID_CREDENTIALS, f"token for missing or disabled user {user_id}")
        return Principal(
            user_id=user.id,
            username=user.username,
            roles=expand_roles(user.roles),
            auth_method="jwt",
            token_id=claims["jti"],
        )

    def authenticate_api_key(self, presented: str) -> Principal:
        parsed = parse_api_key(presented)
        if parsed is None:
            raise AuthenticationError(INVALID_CREDENTIALS, "malformed API key")
        key_id, secret = parsed

        key = self.api_keys.get(key_id)
        matches = secret_matches(secret, key.secret_hash if key else _DUMMY_SECRET_HASH)
        if key is None or not matches:
            raise AuthenticationError(INVALID_CREDENTIALS, f"unknown key or wrong secret for key id {key_id}")

        now = utc_now()
        if not key.is_active(now):
            raise AuthenticationError(INVALID_CREDENTIALS, f"revoked or expired API key {key_id}")

        owner = self.users.get(key.owner_id)
        if owner is None or owner.disabled:
            raise AuthenticationError(INVALID_CREDENTIALS, f"API key {key_id} belongs to a missing or disabled user")

        # A key can never exceed what its owner holds *now*: demoting the owner
        # immediately narrows every key they created.
        effective = expand_roles(key.roles) & expand_roles(owner.roles)
        if not effective:
            raise AuthenticationError(INVALID_CREDENTIALS, f"API key {key_id} no longer grants any role")

        key.last_used_at = now
        return Principal(
            user_id=owner.id,
            username=owner.username,
            roles=effective,
            auth_method="api_key",
            api_key_id=key.key_id,
        )

    # --- API key management ------------------------------------------------------

    def create_api_key(
        self, principal: Principal, *, name: str, roles: frozenset[Role] | None, expires_in_days: int | None
    ) -> tuple[ApiKeyRecord, str]:
        # A leaked key must not be able to mint fresh keys and so outlive its
        # own revocation; creating keys requires an interactive login.
        if principal.auth_method != "jwt":
            raise PermissionDeniedError(
                "API keys can only be created with a bearer token from /auth/token",
                f"key {principal.api_key_id} tried to create another key",
            )
        owner = self.users.get(principal.user_id)
        if owner is None:
            raise AuthenticationError(INVALID_CREDENTIALS, "owner vanished")

        requested = roles if roles is not None else owner.roles
        if not requested <= expand_roles(owner.roles):
            raise PermissionDeniedError("An API key cannot have roles its owner does not have")

        generated = generate_api_key()
        now = utc_now()
        record = ApiKeyRecord(
            key_id=generated.key_id,
            secret_hash=generated.secret_hash,
            owner_id=owner.id,
            name=name,
            roles=requested,
            created_at=now,
            expires_at=now + timedelta(days=expires_in_days) if expires_in_days else None,
        )
        self.api_keys.add(record)
        logger.info("User '%s' created API key %s ('%s')", owner.username, record.key_id, name)
        return record, generated.plaintext

    def list_api_keys(self, principal: Principal) -> list[ApiKeyRecord]:
        return self.api_keys.list_for_owner(principal.user_id)

    def revoke_api_key(self, principal: Principal, key_id: str) -> ApiKeyRecord:
        key = self.api_keys.get(key_id)
        # Someone else's key looks exactly like a missing one (404, not 403),
        # so key ids cannot be probed for existence.
        if key is None or (key.owner_id != principal.user_id and Role.ADMIN not in principal.roles):
            raise AuthResourceNotFoundError(f"API key '{key_id}' not found")
        if key.revoked_at is None:  # revoking twice is a no-op, not an error
            key.revoked_at = utc_now()
            logger.info("User '%s' revoked API key %s", principal.username, key_id)
        return key
