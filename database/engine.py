"""Engine (connection pool) and session factory.

One ``AsyncEngine`` per process owns a pool of database connections, opened
lazily and reused across requests (opening a PostgreSQL connection costs a
TCP handshake, authentication and a backend process: milliseconds each).

Pool settings:

* ``pool_size``: connections kept open; ``max_overflow``: extra ones allowed
  under bursts. Total = size + overflow, which must stay well below
  PostgreSQL's ``max_connections`` across *all* gateway instances.
* ``pool_timeout``: how long a request waits for a free connection before
  failing, instead of queuing forever behind a slow database.
* ``pool_pre_ping``: test a connection before handing it out, so a
  connection killed by a database restart or a firewall is replaced, not
  used and failed.
* ``pool_recycle``: replace connections periodically, before servers or
  proxies close idle ones.
* ``statement_timeout`` (server side): PostgreSQL cancels any statement
  running longer, so a bad query can't hold a connection indefinitely.

Sessions: one short-lived ``AsyncSession`` per unit of work, from
``async_sessionmaker``. ``expire_on_commit=False`` keeps loaded attributes
readable after commit (the async API cannot lazy-load them afterwards).
"""

from pathlib import Path
from urllib.parse import urlsplit

from sqlalchemy import event, text
from sqlalchemy.pool import NullPool
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine
from sqlalchemy.ext.asyncio import AsyncSession

ALEMBIC_INI = Path(__file__).resolve().parent.parent / "alembic.ini"


def create_database_engine(
    url: str,
    *,
    pool_size: int = 10,
    max_overflow: int = 10,
    pool_timeout: float = 5.0,
    statement_timeout_ms: int = 5000,
    application_name: str = "queuingkong-gateway",
    echo: bool = False,
    null_pool: bool = False,
) -> AsyncEngine:
    """``null_pool``: open a fresh connection per use instead of pooling, e.g. behind
    PgBouncer in transaction mode (which pools for you), or when one engine is used
    from several event loops (asyncpg connections belong to the loop that opened them)."""
    if url.startswith("sqlite"):
        # Tests: SQLite has no pool sizing or server settings, and it ignores
        # foreign keys (so no cascades!) unless enabled on every connection.
        engine = create_async_engine(url, echo=echo)

        @event.listens_for(engine.sync_engine, "connect")
        def _enable_foreign_keys(dbapi_connection, _record) -> None:  # noqa: ANN001
            cursor = dbapi_connection.cursor()
            cursor.execute("PRAGMA foreign_keys=ON")
            cursor.close()

        return engine
    pool_options = (
        {"poolclass": NullPool}
        if null_pool
        else {"pool_size": pool_size, "max_overflow": max_overflow, "pool_timeout": pool_timeout,
              "pool_pre_ping": True, "pool_recycle": 1800}
    )
    return create_async_engine(
        url,
        echo=echo,
        **pool_options,
        connect_args={
            "server_settings": {
                "application_name": application_name,  # visible in pg_stat_activity
                "statement_timeout": str(statement_timeout_ms),
            },
            "timeout": pool_timeout,  # TCP connect timeout
        },
    )


def create_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(engine, expire_on_commit=False)


def describe_database_url(url: str) -> str:
    """Driver, host, port and database only: the URL usually embeds a password."""
    parts = urlsplit(url)
    if parts.scheme.startswith("sqlite"):
        return parts.scheme
    return f"{parts.scheme}://{parts.hostname}:{parts.port or 5432}{parts.path}"


async def database_is_available(engine: AsyncEngine) -> bool:
    try:
        async with engine.connect() as connection:
            await connection.execute(text("SELECT 1"))
        return True
    except Exception:  # any driver error means "not available"
        return False


def expected_schema_revision() -> str:
    from alembic.config import Config
    from alembic.script import ScriptDirectory

    return ScriptDirectory.from_config(Config(str(ALEMBIC_INI))).get_current_head()


async def current_schema_revision(engine: AsyncEngine) -> str | None:
    async with engine.connect() as connection:
        try:
            result = await connection.execute(text("SELECT version_num FROM alembic_version"))
        except Exception:
            return None  # no alembic_version table: the database was never migrated
        return result.scalar_one_or_none()


class SchemaOutOfDateError(RuntimeError):
    pass


async def ensure_schema_is_current(engine: AsyncEngine) -> None:
    """Refuse to run against a database whose schema doesn't match the code.

    Migrations are a deliberate deployment step (``alembic upgrade head``),
    not something every gateway instance races to do at startup.
    """
    expected, current = expected_schema_revision(), await current_schema_revision(engine)
    if current != expected:
        raise SchemaOutOfDateError(
            f"Database schema is at revision {current or 'none'}, expected {expected}. "
            "Run: alembic upgrade head"
        )
