"""PostgreSQL implementations of the user and API-key repositories.

Every method is one unit of work: it opens a session, does its work in a
single transaction (``sessions.begin()`` commits on success and rolls back on
any exception) and returns plain records, never ORM objects, so callers can't
accidentally lazy-load or mutate database state outside a transaction.

Uniqueness is enforced by the database (unique constraint on the lowercase
username), not by check-then-insert in Python: with several gateway instances
that check would race. The constraint violation is translated into the same
domain error the in-memory repository raises.
"""

from datetime import datetime
from uuid import UUID

from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from database.models import ApiKeyRow, UserRoleRow, UserRow
from gateway.auth.models import ApiKeyRecord, Role, UserRecord
from gateway.auth.repository import DuplicateUsernameError, LastAdminError, UserNotFoundError, _would_lose_admin


def _user_record(row: UserRow) -> UserRecord:
    return UserRecord(
        id=row.id,
        username=row.username,
        password_hash=row.password_hash,
        roles=frozenset(Role(r.role) for r in row.roles),
        created_at=row.created_at,
        disabled=row.disabled,
    )


def _key_record(row: ApiKeyRow) -> ApiKeyRecord:
    return ApiKeyRecord(
        key_id=row.key_id,
        secret_hash=row.secret_hash,
        owner_id=row.owner_id,
        name=row.name,
        roles=frozenset(Role(r) for r in row.roles),
        created_at=row.created_at,
        expires_at=row.expires_at,
        revoked_at=row.revoked_at,
        last_used_at=row.last_used_at,
    )


class SqlUserRepository:
    def __init__(self, sessions: async_sessionmaker[AsyncSession]) -> None:
        self._sessions = sessions

    async def create(self, user: UserRecord) -> UserRecord:
        row = UserRow(
            id=user.id,
            username=user.username,
            password_hash=user.password_hash,
            disabled=user.disabled,
            created_at=user.created_at,
            roles=[UserRoleRow(role=role.value) for role in sorted(user.roles)],
        )
        try:
            async with self._sessions.begin() as session:
                session.add(row)
        except IntegrityError as exc:
            raise DuplicateUsernameError(f"Username '{user.username}' is already taken") from exc
        return user

    async def get(self, user_id: UUID) -> UserRecord | None:
        async with self._sessions() as session:
            row = await session.get(UserRow, user_id)
            return _user_record(row) if row else None

    async def get_by_username(self, username: str) -> UserRecord | None:
        async with self._sessions() as session:
            row = await session.scalar(select(UserRow).where(UserRow.username == username.lower()))
            return _user_record(row) if row else None

    async def list(self) -> list[UserRecord]:
        async with self._sessions() as session:
            rows = await session.scalars(select(UserRow).order_by(UserRow.username))
            return [_user_record(row) for row in rows]

    async def update(self, username: str, *, roles: frozenset[Role] | None, disabled: bool | None) -> UserRecord:
        """One transaction, with row locks so concurrent demotions can't remove every admin.

        Without locking, two admins demoting each other at the same moment would
        each see "2 active admins", both succeed, and leave none. If the change
        might remove an admin, this locks *all* active admin rows first, in a
        fixed order (by id), so the concurrent transaction waits, then re-counts.
        A fixed lock order also prevents deadlocks between such transactions.

        The count must be a *separate statement after* the locks are held. Under
        PostgreSQL's default READ COMMITTED isolation, a statement that waited for a
        lock still sees other tables (user_roles) as of its own start, i.e. before
        the competing transaction committed. Counting in the locking statement
        itself let two concurrent demotions both see "2 admins" (a test caught
        this). A new statement gets a fresh snapshot and sees the committed change.
        """
        async with self._sessions.begin() as session:
            row = await session.scalar(select(UserRow).where(UserRow.username == username.lower()))
            if row is None:
                raise UserNotFoundError(username)
            current = _user_record(row)
            new_roles = roles if roles is not None else current.roles
            new_disabled = disabled if disabled is not None else current.disabled

            if _would_lose_admin(current, new_roles, new_disabled):
                active_admins = (
                    select(UserRow.id)
                    .join(UserRoleRow)
                    .where(UserRoleRow.role == Role.ADMIN.value, UserRow.disabled.is_(False))
                    .order_by(UserRow.id)
                )
                # 1. Lock every active admin row, in id order (serialises competing demotions).
                await session.execute(active_admins.with_for_update(of=UserRow))
                # 2. Count again in a new statement: fresh snapshot, sees committed changes.
                admin_ids = (await session.scalars(active_admins)).all()
                await session.refresh(row)
                if row.id in admin_ids and len(admin_ids) <= 1:
                    raise LastAdminError(username)
            else:
                await session.refresh(row, with_for_update=True)

            row.disabled = new_disabled
            if roles is not None:
                # Apply the difference: replacing the whole collection would delete
                # and re-insert rows with identical primary keys in one flush.
                wanted = {role.value for role in new_roles}
                for existing in [r for r in row.roles if r.role not in wanted]:
                    row.roles.remove(existing)
                present = {r.role for r in row.roles}
                row.roles.extend(UserRoleRow(role=role) for role in sorted(wanted - present))
                row.updated_at = func.now()  # a role change is a change to the user
            await session.flush()
            return _user_record(row)


class SqlApiKeyRepository:
    def __init__(self, sessions: async_sessionmaker[AsyncSession]) -> None:
        self._sessions = sessions

    async def add(self, key: ApiKeyRecord) -> ApiKeyRecord:
        row = ApiKeyRow(
            key_id=key.key_id,
            owner_id=key.owner_id,
            secret_hash=key.secret_hash,
            name=key.name,
            roles=sorted(role.value for role in key.roles),
            created_at=key.created_at,
            expires_at=key.expires_at,
        )
        try:
            async with self._sessions.begin() as session:
                session.add(row)
        except IntegrityError as exc:
            raise ValueError("key id collision or unknown owner") from exc
        return key

    async def get(self, key_id: str) -> ApiKeyRecord | None:
        async with self._sessions() as session:
            row = await session.get(ApiKeyRow, key_id)
            return _key_record(row) if row else None

    async def list_for_owner(self, owner_id: UUID) -> list[ApiKeyRecord]:
        async with self._sessions() as session:
            rows = await session.scalars(
                select(ApiKeyRow).where(ApiKeyRow.owner_id == owner_id).order_by(ApiKeyRow.created_at)
            )
            return [_key_record(row) for row in rows]

    async def revoke(self, key_id: str, at: datetime) -> ApiKeyRecord | None:
        async with self._sessions.begin() as session:
            # Conditional UPDATE: revoking twice keeps the first timestamp, with no read-then-write race.
            await session.execute(
                update(ApiKeyRow).where(ApiKeyRow.key_id == key_id, ApiKeyRow.revoked_at.is_(None)).values(revoked_at=at)
            )
            row = await session.get(ApiKeyRow, key_id, populate_existing=True)
            return _key_record(row) if row else None

    async def touch(self, key_id: str, at: datetime) -> None:
        async with self._sessions.begin() as session:
            await session.execute(update(ApiKeyRow).where(ApiKeyRow.key_id == key_id).values(last_used_at=at))
