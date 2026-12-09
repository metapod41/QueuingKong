"""The schema: migrations, constraints, cascades (SQLite and PostgreSQL)."""

import uuid
from datetime import UTC, datetime

import pytest
from sqlalchemy import insert, select, text
from sqlalchemy.exc import IntegrityError

from database.engine import (
    SchemaOutOfDateError,
    current_schema_revision,
    ensure_schema_is_current,
    expected_schema_revision,
)
from database.models import ApiKeyRow, ApiUsageRow, Base, UserRoleRow, UserRow

NOW = datetime(2026, 12, 10, tzinfo=UTC)


async def test_migrations_reach_the_expected_revision(db_engine) -> None:
    assert await current_schema_revision(db_engine) == expected_schema_revision() == "0001"
    await ensure_schema_is_current(db_engine)


async def test_migrations_match_the_models(db_engine) -> None:
    """The equivalent of `alembic check`: no drift between models and migrated schema."""
    from alembic.autogenerate import compare_metadata
    from alembic.migration import MigrationContext

    def diff(sync_connection):
        return compare_metadata(MigrationContext.configure(sync_connection, opts={"compare_type": True}),
                                Base.metadata)

    async with db_engine.connect() as connection:
        assert await connection.run_sync(diff) == []


async def test_unmigrated_database_is_refused(tmp_path) -> None:
    from database.engine import create_database_engine

    engine = create_database_engine(f"sqlite+aiosqlite:///{tmp_path / 'empty.db'}")
    with pytest.raises(SchemaOutOfDateError, match="alembic upgrade head"):
        await ensure_schema_is_current(engine)
    await engine.dispose()


async def _user(connection, username: str = "alice") -> uuid.UUID:
    user_id = uuid.uuid4()
    await connection.execute(insert(UserRow).values(id=user_id, username=username, password_hash="h", created_at=NOW,
                                                    updated_at=NOW))
    return user_id


async def test_usernames_must_be_lowercase_and_unique(db_engine) -> None:
    async with db_engine.connect() as connection:
        await _user(connection, "alice")
        with pytest.raises(IntegrityError):
            await _user(connection, "alice")
    async with db_engine.connect() as connection:
        with pytest.raises(IntegrityError):
            await _user(connection, "Alice")  # check constraint: lowercase only


async def test_unknown_roles_are_rejected(db_engine) -> None:
    async with db_engine.begin() as connection:
        user_id = await _user(connection)
    async with db_engine.connect() as connection:
        with pytest.raises(IntegrityError):
            await connection.execute(insert(UserRoleRow).values(user_id=user_id, role="superuser"))


async def test_api_key_needs_an_existing_owner_and_a_sha256(db_engine) -> None:
    async with db_engine.connect() as connection:
        with pytest.raises(IntegrityError):  # foreign key
            await connection.execute(insert(ApiKeyRow).values(
                key_id="0123456789ab", owner_id=uuid.uuid4(), secret_hash="a" * 64, name="k", roles=["user"],
                created_at=NOW))
    async with db_engine.begin() as connection:
        owner = await _user(connection)
    async with db_engine.connect() as connection:
        with pytest.raises(IntegrityError):  # check constraint on the hash length
            await connection.execute(insert(ApiKeyRow).values(
                key_id="0123456789ab", owner_id=owner, secret_hash="short", name="k", roles=["user"], created_at=NOW))


async def test_deleting_a_user_cascades_to_roles_and_keys_but_keeps_usage(db_engine) -> None:
    async with db_engine.begin() as connection:
        owner = await _user(connection)
        await connection.execute(insert(UserRoleRow).values(user_id=owner, role="admin"))
        await connection.execute(insert(ApiKeyRow).values(
            key_id="0123456789ab", owner_id=owner, secret_hash="a" * 64, name="k", roles=["user"], created_at=NOW))
        await connection.execute(insert(ApiUsageRow).values(
            occurred_at=NOW, route_name="r", method="GET", path="/x", status_code=200, duration_ms=3,
            user_id=owner, api_key_id="0123456789ab"))

        await connection.execute(text("DELETE FROM users"))

        assert (await connection.execute(select(UserRoleRow))).all() == []
        assert (await connection.execute(select(ApiKeyRow))).all() == []
        usage = (await connection.execute(select(ApiUsageRow.user_id, ApiUsageRow.api_key_id))).one()
        assert tuple(usage) == (None, None)  # history kept, links set to NULL


async def test_usage_status_codes_are_checked(db_engine) -> None:
    async with db_engine.connect() as connection:
        with pytest.raises(IntegrityError):
            await connection.execute(insert(ApiUsageRow).values(
                occurred_at=NOW, route_name="r", method="GET", path="/", status_code=999, duration_ms=1))


async def test_timestamps_come_back_timezone_aware(db_engine) -> None:
    async with db_engine.begin() as connection:
        await _user(connection)
        created = await connection.scalar(select(UserRow.created_at))
    assert created.tzinfo is not None and created.utcoffset().total_seconds() == 0


async def test_downgrade_removes_everything(db_engine) -> None:
    from database.migrate import downgrade, upgrade

    await downgrade(db_engine)
    assert await current_schema_revision(db_engine) is None
    await upgrade(db_engine)  # and the cycle is repeatable
    assert await current_schema_revision(db_engine) == "0001"
