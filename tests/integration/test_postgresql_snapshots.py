import asyncio
import os
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from sqlalchemy import Column, Integer, MetaData, String, Table, func, select, update
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from sync_sdk import Mutation, RetryableError, SnapshotUnsupported, snapshot_checksum
from sync_sdk.adapters.sqlalchemy import (
    retention_pins,
    snapshot_records,
    snapshot_sessions,
    sync_metadata,
)
from sync_sdk.adapters.sqlalchemy_config import SQLAlchemyConfig


def _postgres_url() -> str:
    url = os.getenv("SYNC_TEST_POSTGRES_URL")
    if not url:
        pytest.skip("SYNC_TEST_POSTGRES_URL is not configured")
    if "test" not in (make_url(url).database or "").lower():
        raise ValueError("Live snapshot tests require a test database")
    return url


def _mutation(entity_id: str, title: str) -> Mutation:
    return Mutation(
        mutation_id=uuid4(),
        client_id="snapshot-test",
        entity="tasks",
        entity_id=entity_id,
        operation="create",
        payload={"title": title},
        base_version=0,
        created_at=datetime.now(UTC),
    )


@pytest.fixture
async def deployment():
    engine = create_async_engine(_postgres_url(), pool_pre_ping=True)
    metadata = MetaData()
    tasks = Table(
        "sync_snapshot_test_tasks",
        metadata,
        Column("id", Integer, primary_key=True),
        Column("title", String(200), nullable=False),
    )
    config = SQLAlchemyConfig()
    binding = config.register_table("tasks", tasks, fields={"title": "title"})
    try:
        await config.create_tables(engine)
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        yield engine, sessions, config, binding, tasks
    finally:
        async with engine.begin() as connection:
            await connection.run_sync(metadata.drop_all)
            await connection.run_sync(sync_metadata.drop_all)
        await engine.dispose()


async def test_postgresql_snapshot_is_durable_immutable_and_pinned(deployment):
    _, sessions, config, _, _ = deployment
    gateway = config.build(sessions, snapshot_projection="tasks-v1")
    await gateway.apply_mutations(
        [_mutation(str(index), f"task-{index}") for index in range(3)]
    )

    descriptor = await gateway.create_snapshot("tasks-v1")
    repeated = await gateway.create_snapshot("tasks-v1")
    assert repeated == descriptor
    assert (descriptor.record_count, descriptor.high_water) == (3, 3)

    # A new gateway process can serve the same durable immutable session.
    restarted = config.build(sessions, snapshot_projection="tasks-v1")
    first = await restarted.read_snapshot(descriptor.snapshot_id, None, 2)
    await gateway.apply_mutations([_mutation("4", "later")])
    second = await restarted.read_snapshot(
        descriptor.snapshot_id, first.next_page_token, 2
    )
    records = [*first.records, *second.records]
    assert len(records) == 3
    assert snapshot_checksum(records) == descriptor.checksum
    assert {record.entity_id for record in records} == {"0", "1", "2"}

    async with sessions() as session:
        assert (
            await session.scalar(select(func.count()).select_from(snapshot_sessions))
            == 1
        )
        assert (
            await session.scalar(select(func.count()).select_from(snapshot_records))
            == 3
        )
        pin = (
            await session.execute(
                select(
                    retention_pins.c.epoch,
                    retention_pins.c.cursor,
                    retention_pins.c.expires_at,
                )
            )
        ).one()
    assert pin.epoch == descriptor.epoch
    assert pin.cursor == descriptor.high_water
    assert pin.expires_at == descriptor.expires_at
    assert await gateway.store.storage_growth() == {
        "change_feed_entries": 4,
        "processed_mutations": 4,
        "relay_checkpoints": 0,
        "snapshot_sessions": 1,
        "retention_pins": 1,
    }

    # close is intentionally advisory: shared sessions and their pins live to TTL.
    await restarted.close_snapshot(descriptor.snapshot_id)
    async with sessions() as session:
        assert (
            await session.scalar(select(func.count()).select_from(retention_pins)) == 1
        )


async def test_postgresql_snapshot_blocks_same_scope_write_until_capture_commits(
    deployment,
):
    _, sessions, config, binding, _ = deployment
    gateway = config.build(sessions, snapshot_projection="tasks-v1")
    await gateway.apply_mutations([_mutation("1", "before")])
    entered = asyncio.Event()
    release = asyncio.Event()
    original = binding.read_rows

    async def paused(*args, **kwargs):
        entered.set()
        await release.wait()
        return await original(*args, **kwargs)

    binding.read_rows = paused
    capture = asyncio.create_task(gateway.create_snapshot("tasks-v1"))
    await asyncio.wait_for(entered.wait(), 5)
    write = asyncio.create_task(gateway.apply_mutations([_mutation("2", "after")]))
    await asyncio.sleep(0.1)
    assert not write.done()
    release.set()
    descriptor = await capture
    await write
    page = await gateway.read_snapshot(descriptor.snapshot_id, None, 100)
    assert descriptor.high_water == 1
    assert [record.entity_id for record in page.records] == ["1"]


async def test_postgresql_snapshot_expiry_cleans_session_records_and_pin(deployment):
    _, sessions, config, _, _ = deployment
    gateway = config.build(sessions, snapshot_projection="tasks-v1")
    await gateway.apply_mutations([_mutation("1", "before")])
    expired = await gateway.create_snapshot("tasks-v1")
    async with sessions.begin() as session:
        past = datetime.now(UTC) - timedelta(seconds=1)
        await session.execute(update(snapshot_sessions).values(expires_at=past))
        await session.execute(update(retention_pins).values(expires_at=past))

    replacement = await gateway.create_snapshot("tasks-v1")
    assert replacement.snapshot_id != expired.snapshot_id
    async with sessions() as session:
        assert (
            await session.scalar(select(func.count()).select_from(snapshot_sessions))
            == 1
        )
        assert (
            await session.scalar(select(func.count()).select_from(snapshot_records))
            == 1
        )
        assert (
            await session.scalar(select(func.count()).select_from(retention_pins)) == 1
        )
    with pytest.raises(RetryableError, match="expired or is unavailable"):
        await gateway.read_snapshot(expired.snapshot_id, None, 100)


async def test_postgresql_snapshot_fails_closed_for_unversioned_rows(deployment):
    _, sessions, config, _, tasks = deployment
    gateway = config.build(sessions, snapshot_projection="tasks-v1")
    async with sessions.begin() as session:
        await session.execute(tasks.insert().values(id=99, title="outside gateway"))
    with pytest.raises(SnapshotUnsupported):
        await gateway.create_snapshot("tasks-v1")
