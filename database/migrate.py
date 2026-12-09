"""Run migrations from code: ``python -m database.migrate`` or ``await upgrade(engine)``.

Equivalent to ``alembic upgrade head``; used by tests to build schemas the
same way production does (so the migrations themselves are tested).
"""

import asyncio

from alembic import command
from alembic.config import Config
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import AsyncEngine

from database.engine import ALEMBIC_INI


def _config(connection: Connection) -> Config:
    config = Config(str(ALEMBIC_INI))
    config.attributes["connection"] = connection
    config.attributes["configure_logger"] = False  # keep the application's logging setup
    return config


async def upgrade(engine: AsyncEngine, revision: str = "head") -> None:
    async with engine.begin() as connection:
        await connection.run_sync(lambda sync: command.upgrade(_config(sync), revision))


async def downgrade(engine: AsyncEngine, revision: str = "base") -> None:
    async with engine.begin() as connection:
        await connection.run_sync(lambda sync: command.downgrade(_config(sync), revision))


async def _main() -> None:
    from database.engine import create_database_engine, describe_database_url
    from gateway.config import GatewaySettings

    settings = GatewaySettings()
    if settings.database_url is None:
        raise SystemExit("GATEWAY_DATABASE_URL is not set")
    url = settings.database_url.get_secret_value()
    engine = create_database_engine(url)
    try:
        await upgrade(engine)
    finally:
        await engine.dispose()
    print(f"Database at {describe_database_url(url)} is at the latest schema revision.")


if __name__ == "__main__":
    asyncio.run(_main())
