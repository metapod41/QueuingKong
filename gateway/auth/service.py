"""Authentication and account-management logic, independent of HTTP and of storage.

Storage is behind the async repository interfaces (in-memory or PostgreSQL).

Hot-path caching: every authenticated request needs the caller's user record
(and API key record). Going to the database for each would add a round trip
to every request, so records are cached per gateway process for
``cache_seconds``. Changes made through *this* process invalidate its cache
immediately; changes made through another gateway instance apply here
within ``cache_seconds``. That's the trade-off between database load and how
quickly a disabled account or revoked key takes effect fleet-wide.

``last_used_at`` on API keys is written at most once per
``TOUCH_INTERVAL``: recording every use would turn each read into a write.
"""

import logging
import time
from collections.abc import Callable
from datetime import datetime, timedelta
from typing import Generic, TypeVar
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
from gateway.auth.repository import (
    ApiKeyRepository,
    DuplicateUsernameError,
    LastAdminError,
    UserNotFoundError,
    UserRepository,
)
from gateway.auth.tokens import InvalidTokenError, TokenService

logger = logging.getLogger(__name__)

INVALID_CREDENTIALS = "Invalid or expired credentials"
INCORRECT_LOGIN = "Incorrect username or password"
# Compared against when a key id is unknown, so unknown and wrong keys cost the same.
_DUMMY_SECRET_HASH = hash_secret("dummy-secret-for-timing-equalisation")
TOUCH_INTERVAL = timedelta(seconds=60)

K = TypeVar("K")
V = TypeVar("V")


class TtlCache(Generic[K, V]):
    """A tiny per-process cache; entries expire ``ttl`` seconds after being stored."""

    def __init__(self, ttl: float, clock: Callable[[], float] = time.monotonic, max_entries: int = 10_000) -> None:
        self._ttl = ttl
        self._clock = clock
        self._max = max_entries
        self._entries: dict[K, tuple[float, V | None]] = {}

    def get(self, key: K) -> tuple[bool, V | None]:
        entry = self._entries.get(key)
        if entry is None or entry[0] <= self._clock():
            return False, None
        return True, entry[1]

    def put(self, key: K, value: V | None) -> None:
        if self._ttl <= 0:
            return
        if len(self._entries) >= self._max:
            self._entries.clear()  # crude but bounded; entries are cheap to reload
        self._entries[key] = (self._clock() + self._ttl, value)

    def invalidate(self, key: K) -> None:
        self._entries.pop(key, None)


class AuthService:
    def __init__(
        self,
        users: UserRepository,
        api_keys: ApiKeyRepository,
        passwords: PasswordService,
        tokens: TokenService,
        *,
        allow_self_registration: bool,
        cache_seconds: float = 5.0,
        now: Callable[[], datetime] = utc_now,
    ) -> None:
        self.users = users
        self.api_keys = api_keys
        self.passwords = passwords
        self.tokens = tokens
        self.allow_self_registration = allow_self_registration
        self.now = now
        self._user_cache: TtlCache[UUID, UserRecord] = TtlCache(cache_seconds)
        self._key_cache: TtlCache[str, ApiKeyRecord] = TtlCache(cache_seconds)

    # --- Cached reads -------------------------------------------------------------

    async def _user(self, user_id: UUID) -> UserRecord | None:
        hit, user = self._user_cache.get(user_id)
        if not hit:
            user = await self.users.get(user_id)
            self._user_cache.put(user_id, user)  # misses are cached too: forged ids can't hammer the DB
        return user

    async def _key(self, key_id: str) -> ApiKeyRecord | None:
        hit, key = self._key_cache.get(key_id)
        if not hit:
            key = await self.api_keys.get(key_id)
            self._key_cache.put(key_id, key)
        return key

    # --- Accounts -------------------------------------------------------------

    async def create_user(self, username: str, password: str, roles: frozenset[Role]) -> UserRecord:
        password_hash = await self.passwords.hash(password)
        user = UserRecord(
            id=uuid4(),
            username=username.lower(),
            password_hash=password_hash,
            roles=roles,
            created_at=self.now(),
        )
        try:
            # Uniqueness is decided by the repository (a unique constraint in
            # PostgreSQL), so concurrent sign-ups for one name can't both win.
            created = await self.users.create(user)
        except DuplicateUsernameError as exc:
            raise AccountConflictError(f"Username '{user.username}' is already taken") from exc
        self._user_cache.invalidate(created.id)
        return created

    async def register(self, username: str, password: str) -> UserRecord:
        if not self.allow_self_registration:
            raise PermissionDeniedError("Self-registration is disabled")
        return await self.create_user(username, password, frozenset({Role.USER}))

    async def ensure_bootstrap_admin(self, username: str, password: str) -> None:
        """Create the first admin from configuration; never modify an existing account."""
        if await self.users.get_by_username(username) is not None:
            logger.info("Bootstrap admin '%s' already exists; leaving it unchanged", username.lower())
            return
        try:
            await self.create_user(username, password, frozenset({Role.ADMIN}))
        except AccountConflictError:
            return  # another gateway instance created it at the same moment
        logger.info("Created bootstrap admin '%s'", username.lower())

    async def list_users(self) -> list[UserRecord]:
        return await self.users.list()

    async def get_user(self, user_id: UUID) -> UserRecord | None:
        return await self._user(user_id)

    async def update_user(
        self, username: str, *, roles: frozenset[Role] | None = None, disabled: bool | None = None
    ) -> UserRecord:
        try:
            user = await self.users.update(username, roles=roles, disabled=disabled)
        except UserNotFoundError:
            raise AuthResourceNotFoundError(f"User '{username.lower()}' not found") from None
        except LastAdminError:
            # Without at least one admin nobody could ever manage accounts again.
            raise AccountConflictError("Cannot remove or disable the last active admin") from None
        self._user_cache.invalidate(user.id)
        return user

    # --- Login and authentication -----------------------------------------------

    async def login(self, username: str, password: str) -> IssuedToken:
        user = await self.users.get_by_username(username)
        valid = await self.passwords.verify(password, user.password_hash if user else None)
        if user is None or not valid:
            # !r escapes newlines, so a crafted username cannot forge log lines.
            raise AuthenticationError(INCORRECT_LOGIN, f"failed login for {username.lower()[:64]!r}")
        if user.disabled:
            raise AuthenticationError(INCORRECT_LOGIN, f"login attempt by disabled user '{user.username}'")
        return self.tokens.issue(user)

    async def authenticate_token(self, token: str) -> Principal:
        try:
            claims = self.tokens.verify(token)
            user_id = UUID(claims["sub"])
        except (InvalidTokenError, ValueError) as exc:
            raise AuthenticationError(INVALID_CREDENTIALS, f"rejected bearer token ({exc})") from exc

        # The user's *current* record decides, so disabling an account or
        # changing roles applies within the cache TTL, not when the token expires.
        user = await self._user(user_id)
        if user is None or user.disabled:
            raise AuthenticationError(INVALID_CREDENTIALS, f"token for missing or disabled user {user_id}")
        return Principal(
            user_id=user.id,
            username=user.username,
            roles=expand_roles(user.roles),
            auth_method="jwt",
            token_id=claims["jti"],
        )

    async def authenticate_api_key(self, presented: str) -> Principal:
        parsed = parse_api_key(presented)
        if parsed is None:
            raise AuthenticationError(INVALID_CREDENTIALS, "malformed API key")
        key_id, secret = parsed

        key = await self._key(key_id)
        matches = secret_matches(secret, key.secret_hash if key else _DUMMY_SECRET_HASH)
        if key is None or not matches:
            raise AuthenticationError(INVALID_CREDENTIALS, f"unknown key or wrong secret for key id {key_id}")

        now = self.now()
        if not key.is_active(now):
            raise AuthenticationError(INVALID_CREDENTIALS, f"revoked or expired API key {key_id}")

        owner = await self._user(key.owner_id)
        if owner is None or owner.disabled:
            raise AuthenticationError(INVALID_CREDENTIALS, f"API key {key_id} belongs to a missing or disabled user")

        # A key can never exceed what its owner holds *now*.
        effective = expand_roles(key.roles) & expand_roles(owner.roles)
        if not effective:
            raise AuthenticationError(INVALID_CREDENTIALS, f"API key {key_id} no longer grants any role")

        if key.last_used_at is None or now - key.last_used_at >= TOUCH_INTERVAL:
            await self.api_keys.touch(key_id, now)
            self._key_cache.invalidate(key_id)
        return Principal(
            user_id=owner.id,
            username=owner.username,
            roles=effective,
            auth_method="api_key",
            api_key_id=key.key_id,
        )

    # --- API key management ------------------------------------------------------

    async def create_api_key(
        self, principal: Principal, *, name: str, roles: frozenset[Role] | None, expires_in_days: int | None
    ) -> tuple[ApiKeyRecord, str]:
        # A leaked key must not be able to mint fresh keys and so outlive its
        # own revocation; creating keys requires an interactive login.
        if principal.auth_method != "jwt":
            raise PermissionDeniedError(
                "API keys can only be created with a bearer token from /auth/token",
                f"key {principal.api_key_id} tried to create another key",
            )
        owner = await self.users.get(principal.user_id)
        if owner is None:
            raise AuthenticationError(INVALID_CREDENTIALS, "owner vanished")

        requested = roles if roles is not None else owner.roles
        if not requested <= expand_roles(owner.roles):
            raise PermissionDeniedError("An API key cannot have roles its owner does not have")

        generated = generate_api_key()
        now = self.now()
        record = ApiKeyRecord(
            key_id=generated.key_id,
            secret_hash=generated.secret_hash,
            owner_id=owner.id,
            name=name,
            roles=requested,
            created_at=now,
            expires_at=now + timedelta(days=expires_in_days) if expires_in_days else None,
        )
        await self.api_keys.add(record)
        self._key_cache.invalidate(record.key_id)  # a cached "unknown key" must not linger
        logger.info("User '%s' created API key %s ('%s')", owner.username, record.key_id, name)
        return record, generated.plaintext

    async def list_api_keys(self, principal: Principal) -> list[ApiKeyRecord]:
        return await self.api_keys.list_for_owner(principal.user_id)

    async def revoke_api_key(self, principal: Principal, key_id: str) -> ApiKeyRecord:
        key = await self.api_keys.get(key_id)
        # Someone else's key looks exactly like a missing one (404, not 403),
        # so key ids cannot be probed for existence.
        if key is None or (key.owner_id != principal.user_id and Role.ADMIN not in principal.roles):
            raise AuthResourceNotFoundError(f"API key '{key_id}' not found")
        revoked = await self.api_keys.revoke(key_id, self.now())
        self._key_cache.invalidate(key_id)
        if key.revoked_at is None:
            logger.info("User '%s' revoked API key %s", principal.username, key_id)
        return revoked or key
