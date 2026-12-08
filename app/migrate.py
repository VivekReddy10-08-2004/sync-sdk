"""Explicit administrative initialization for the reference deployment."""

import asyncio

from app.db.models import Base
from app.db.session import engine
from sync_sdk.adapters.sqlalchemy import initialize_sync_metadata


async def migrate() -> None:
    try:
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
        await initialize_sync_metadata(engine)
    finally:
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(migrate())
