"""One-shot persistent client used by the reference deployment profile."""

import asyncio
from dataclasses import asdict
from pathlib import Path

import httpx

from app.config import settings
from sync_sdk import SQLiteStore, SyncClient


async def sync_once() -> None:
    database = Path(settings.client_database)
    database.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    async with httpx.AsyncClient(base_url=settings.sync_base_url) as http:
        with SQLiteStore(database, client_id=settings.client_id) as store:
            report = await SyncClient(store, http=http).sync_once()
            print(asdict(report))


if __name__ == "__main__":
    asyncio.run(sync_once())
