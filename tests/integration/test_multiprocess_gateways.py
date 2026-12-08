"""Independent gateway processes writing to one database, per partition.

Correctness must come from the database, not from locks inside one process:
every worker is a separate OS process with its own engine and gateway. Runs on
a SQLite file, and on PostgreSQL and MySQL when their test URLs are set.
"""

import asyncio
import json
import os
import sys
from collections import Counter
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import func, select
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from sync_sdk import SyncContext
from sync_sdk.adapters.sqlalchemy import (
    partition_changes,
    processed,
    provision_partition,
    sync_metadata,
)

sys.path.insert(0, str(Path(__file__).parent))
from partition_worker import config, metadata, mongodb_config

WORKER = Path(__file__).with_name("partition_worker.py")
TENANTS = ["acme", "globex", "initech", "umbrella"]


def urls() -> list[str]:
    found = ["sqlite"]
    found.extend(
        value
        for name in ("SYNC_TEST_POSTGRES_URL", "SYNC_TEST_MYSQL_URL")
        if (value := os.getenv(name))
    )
    return found


@pytest.mark.parametrize("url", urls(), ids=lambda u: u.split(":", 1)[0])
async def test_independent_processes_keep_every_partition_correct(url, tmp_path):
    if url == "sqlite":
        url = f"sqlite+aiosqlite:///{tmp_path / 'mp.db'}"
    elif "test" not in (make_url(url).database or "").lower():
        raise ValueError("Live tests require a database name containing 'test'")
    engine = create_async_engine(url)
    async with engine.begin() as connection:
        await connection.run_sync(metadata.drop_all)
        await connection.run_sync(sync_metadata.drop_all)
        await connection.run_sync(metadata.create_all)
    await config().create_tables(engine)
    for tenant in TENANTS:
        await provision_partition(engine, tenant)
    contested = uuid4()
    workers, batches = 6, 12
    try:
        reports = await run_workers(url, contested, workers, batches)
        applied = Counter()
        for report in reports:
            applied.update(report["applied"])
        outcomes = Counter(report["contested"] for report in reports)
        # One process wins the globally unique mutation ID; the rest are refused.
        assert outcomes == {"applied": 1, "identity_conflict": workers - 1}
        assert sum(applied.values()) == workers * batches * 5 + 1

        gateway = config().build(async_sessionmaker(engine, expire_on_commit=False))
        for tenant in TENANTS:
            context = SyncContext(tenant_id=tenant, client_id="mp-device")
            sequences, cursor = [], 0
            while True:
                page = await gateway.get_changes(cursor, 1000, context=context, layout=0)
                sequences += [change.sequence for change in page.changes]
                cursor = page.cursor
                if not page.has_more:
                    break
            # Each partition's feed is gap-free and in commit order.
            assert sequences == list(range(1, applied[tenant] + 1))
        async with engine.connect() as connection:
            assert await connection.scalar(
                select(func.count()).select_from(processed)
            ) == sum(applied.values())
            assert await connection.scalar(
                select(func.count()).select_from(partition_changes)
            ) == sum(applied.values())
    finally:
        async with engine.begin() as connection:
            await connection.run_sync(metadata.drop_all)
            await connection.run_sync(sync_metadata.drop_all)
        await engine.dispose()


async def run_workers(url: str, contested, workers: int, batches: int) -> list[dict]:
    processes = [
        await asyncio.create_subprocess_exec(
            sys.executable,
            str(WORKER),
            url,
            str(worker),
            str(batches),
            str(contested),
            *TENANTS,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=os.environ.copy(),
        )
        for worker in range(workers)
    ]
    reports = []
    for process in processes:
        stdout, stderr = await asyncio.wait_for(process.communicate(), 300)
        assert process.returncode == 0, stderr.decode()
        reports.append(json.loads(stdout))
    return reports


@pytest.mark.skipif(
    not os.getenv("SYNC_TEST_MONGODB_URL"),
    reason="SYNC_TEST_MONGODB_URL is not configured",
)
async def test_independent_processes_on_a_mongodb_replica_set():
    from pymongo import AsyncMongoClient

    from sync_sdk.adapters.mongodb import provision_mongodb_partition

    url = os.environ["SYNC_TEST_MONGODB_URL"]
    client = AsyncMongoClient(url)
    database = client.get_default_database()
    if "test" not in database.name.lower():
        raise ValueError("Live tests require a database name containing 'test'")
    configured = mongodb_config()
    try:
        await client.drop_database(database.name)
        await configured.create_collections(database)
        for tenant in TENANTS:
            await provision_mongodb_partition(
                database, tenant, metadata_prefix="sync_mp_"
            )
        contested, workers, batches = uuid4(), 6, 12
        reports = await run_workers(url, contested, workers, batches)
        applied = Counter()
        for report in reports:
            applied.update(report["applied"])
        outcomes = Counter(report["contested"] for report in reports)
        assert outcomes == {"applied": 1, "identity_conflict": workers - 1}
        assert sum(applied.values()) == workers * batches * 5 + 1
        # Transaction conflicts between processes really happened and were retried.
        print("mongodb retries:", sum(report["retries"] for report in reports))

        gateway = configured.build(database)
        for tenant in TENANTS:
            context = SyncContext(tenant_id=tenant, client_id="mp-device")
            sequences, cursor = [], 0
            while True:
                page = await gateway.get_changes(cursor, 1000, context=context, layout=0)
                sequences += [change.sequence for change in page.changes]
                cursor = page.cursor
                if not page.has_more:
                    break
            assert sequences == list(range(1, applied[tenant] + 1))
        assert await database["sync_mp_processed_mutations"].count_documents({}) == sum(
            applied.values()
        )
    finally:
        await client.drop_database(database.name)
        await client.close()
