"""One independent gateway process for the multi-process partition test.

Usage: partition_worker.py DATABASE_URL WORKER BATCHES CONTESTED_ID TENANT...

Each process builds its own engine and gateway, so nothing is shared with the
other workers except the database. It prints one JSON report on stdout.
"""

import asyncio
import json
import sys
from datetime import UTC, datetime
from uuid import UUID, uuid4

from sqlalchemy import Column, Integer, MetaData, String, Table
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from sync_sdk import Mutation, RetryableError, SyncContext
from sync_sdk.adapters.sqlalchemy_config import SQLAlchemyConfig
from sync_sdk.ports import MutationIdentityConflict

metadata = MetaData()
tasks = Table(
    "sync_mp_tasks",
    metadata,
    Column("tenant_id", String(64), primary_key=True),
    Column("id", Integer, primary_key=True, autoincrement=False),
    Column("title", String(200), nullable=False),
)


def config() -> SQLAlchemyConfig:
    result = SQLAlchemyConfig(partitioned=True)
    result.register_table("tasks", tasks, tenant_column="tenant_id")
    return result


def mongodb_config():
    from sync_sdk.adapters.mongodb import MongoDBConfig

    result = MongoDBConfig(metadata_prefix="sync_mp_", partitioned=True)
    result.register_collection(
        "tasks", "sync_mp_tasks", fields={"title": "title"}, tenant_field="tenant_id"
    )
    return result


def create(context: SyncContext, entity_id: int, mutation_id: UUID | None = None):
    return Mutation(
        mutation_id=mutation_id or uuid4(),
        client_id=context.client_id,
        entity="tasks",
        entity_id=str(entity_id),
        operation="create",
        payload={"title": f"{context.tenant_id}-{entity_id}"},
        base_version=0,
        created_at=datetime.now(UTC),
    )


async def main(url: str, worker: int, batches: int, contested: UUID, tenants: list[str]):
    if url.startswith("mongodb"):
        from pymongo import AsyncMongoClient

        mongo = AsyncMongoClient(url)
        gateway = mongodb_config().build(mongo.get_default_database())
        close = mongo.close
    else:
        engine = create_async_engine(url)
        gateway = config().build(async_sessionmaker(engine, expire_on_commit=False))
        close = engine.dispose
    applied: dict[str, int] = {tenant: 0 for tenant in tenants}
    retries = 0
    contested_outcome = None

    async def submit(context: SyncContext, batch: list[Mutation]):
        nonlocal retries
        for _ in range(500):
            try:
                return await gateway.apply_mutations(batch, context=context, layout=0)
            except RetryableError:
                retries += 1
                await asyncio.sleep(0.005)
        raise RuntimeError("gave up after 500 retries")

    try:
        for n in range(batches):
            tenant = tenants[(worker + n) % len(tenants)]
            context = SyncContext(tenant_id=tenant, client_id="mp-device")
            base = (worker * batches + n) * 10
            results = await submit(context, [create(context, base + i) for i in range(5)])
            applied[tenant] += sum(r.status == "applied" for r in results)
        context = SyncContext(tenant_id=tenants[worker % len(tenants)], client_id="mp-device")
        try:
            [result] = await submit(context, [create(context, 10**9 + worker, contested)])
            contested_outcome = result.status
        except MutationIdentityConflict:
            contested_outcome = "identity_conflict"
        if contested_outcome == "applied":
            applied[context.tenant_id] += 1
    finally:
        await close()
    print(json.dumps({"applied": applied, "retries": retries, "contested": contested_outcome}))


if __name__ == "__main__":
    asyncio.run(
        main(
            sys.argv[1],
            int(sys.argv[2]),
            int(sys.argv[3]),
            UUID(sys.argv[4]),
            sys.argv[5:],
        )
    )
