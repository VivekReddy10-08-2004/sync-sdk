import asyncio
import os
import shutil
import sys
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import httpx
import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from sqlalchemy import (
    Column,
    Integer,
    MetaData,
    String,
    Table,
    func,
    select,
    text,
    update,
)
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from sync_sdk import (
    Mutation,
    RecoveryRequired,
    RetryableError,
    SnapshotUnsupported,
    SQLiteStore,
    SyncClient,
    SyncContext,
    snapshot_checksum,
)
from sync_sdk.adapters.direct import DirectTransport
from sync_sdk.adapters.sqlalchemy import (
    processed,
    provision_partition,
    retention_pins,
    rotate_sync_epoch,
    snapshot_records,
    snapshot_sessions,
    sync_metadata,
)
from sync_sdk.adapters.sqlalchemy_config import SQLAlchemyConfig
from sync_sdk.integrations.fastapi import create_sync_router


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


@pytest.fixture
async def tenant_deployment():
    engine = create_async_engine(_postgres_url())
    metadata = MetaData()
    tasks = Table(
        "sync_snapshot_test_tenant_tasks",
        metadata,
        Column("tenant_id", String(191), primary_key=True),
        Column("id", Integer, primary_key=True),
        Column("title", String(200), nullable=False),
    )
    config = SQLAlchemyConfig(partitioned=True)
    binding = config.register_table("tasks", tasks, tenant_column="tenant_id")
    try:
        await config.create_tables(engine)
        for tenant in ("a", "b"):
            await provision_partition(
                engine, tenant, partition_id=f"partition-{tenant}"
            )
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        yield config.build(sessions, snapshot_projection="tasks-v1"), binding
    finally:
        async with engine.begin() as connection:
            await connection.run_sync(metadata.drop_all)
            await connection.run_sync(sync_metadata.drop_all)
        await engine.dispose()


async def test_postgresql_snapshot_sessions_and_tokens_are_scope_bound(
    tenant_deployment,
):
    gateway, _ = tenant_deployment
    a = SyncContext(tenant_id="a", client_id="snapshot-test")
    b = SyncContext(tenant_id="b", client_id="snapshot-test")
    for context in (a, b):
        await gateway.apply_mutations(
            [_mutation(str(i), context.tenant_id) for i in range(2)],
            context=context,
            layout=0,
        )
    first = await gateway.create_snapshot("tasks-v1", context=a, layout=0)
    second = await gateway.create_snapshot("tasks-v1", context=b, layout=0)
    page = await gateway.read_snapshot(first.snapshot_id, None, 1, context=a, layout=0)
    assert page.records[0].payload == {"title": "a"}
    assert page.next_page_token
    with pytest.raises(RetryableError, match="unavailable"):
        await gateway.read_snapshot(first.snapshot_id, None, context=b, layout=0)
    with pytest.raises(ValueError, match="Invalid snapshot page token"):
        await gateway.read_snapshot(
            second.snapshot_id, page.next_page_token, context=b, layout=0
        )

    app = FastAPI()
    app.include_router(create_sync_router(lambda: gateway, get_context=lambda: b))
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://gateway"
    ) as http:
        for snapshot_id in (first.snapshot_id, "absent-session"):
            unavailable = await http.get(
                f"/v1/sync/snapshots/{snapshot_id}", params={"layout": 0}
            )
            assert unavailable.status_code == 503
            assert unavailable.json() == {"detail": {"code": "retryable_error"}}
        invalid = await http.get(
            f"/v1/sync/snapshots/{second.snapshot_id}",
            params={"layout": 0, "token": page.next_page_token},
        )
        assert invalid.status_code == 422
        assert page.next_page_token not in invalid.text
        closed = await http.delete(
            f"/v1/sync/snapshots/{first.snapshot_id}", params={"layout": 0}
        )
        missing = await http.delete(
            "/v1/sync/snapshots/absent-session", params={"layout": 0}
        )
        assert (closed.status_code, closed.content) == (
            missing.status_code,
            missing.content,
        )
    continued = await gateway.read_snapshot(
        first.snapshot_id, page.next_page_token, 1, context=a, layout=0
    )
    assert continued.records[0].payload == {"title": "a"}


@pytest.mark.parametrize("cancel", [False, True])
async def test_postgresql_snapshot_quota_serializes_tenant_captures(
    tenant_deployment, monkeypatch, cancel
):
    gateway, binding = tenant_deployment
    monkeypatch.setattr("sync_sdk.adapters.sqlalchemy._SNAPSHOT_MAX_ACTIVE", 1)
    a = SyncContext(tenant_id="a", client_id="snapshot-test")
    b = SyncContext(tenant_id="b", client_id="snapshot-test")
    capturing = asyncio.Event()
    release = asyncio.Event()
    original = binding.read_rows

    async def pause_first(*args, **kwargs):
        if kwargs["tenant_id"] == "a":
            capturing.set()
            await release.wait()
        return await original(*args, **kwargs)

    monkeypatch.setattr(binding, "read_rows", pause_first)
    first = asyncio.create_task(
        gateway.create_snapshot("tasks-v1", context=a, layout=0)
    )
    second = None
    try:
        await asyncio.wait_for(capturing.wait(), 5)
        second = asyncio.create_task(
            gateway.create_snapshot("tasks-v1", context=b, layout=0)
        )
        async with asyncio.timeout(5), gateway.store.session_factory() as session:
            while not await session.scalar(
                text(
                    "SELECT EXISTS (SELECT 1 FROM pg_locks "
                    "WHERE relation='sync_snapshot_sessions'::regclass "
                    "AND mode='ShareRowExclusiveLock' AND NOT granted)"
                )
            ):
                assert not second.done(), (
                    "The second capture did not wait for the quota lock"
                )
                await asyncio.sleep(0.01)
        if cancel:
            first.cancel()
            with pytest.raises(asyncio.CancelledError):
                await first
            assert (await asyncio.wait_for(second, 5)).partition_id == "partition-b"
        else:
            release.set()
            assert (await asyncio.wait_for(first, 5)).partition_id == "partition-a"
            with pytest.raises(RetryableError, match="session limit"):
                await asyncio.wait_for(second, 5)
        growth = await gateway.store.storage_growth()
        assert growth["snapshot_sessions"] == growth["retention_pins"] == 1
    finally:
        first.cancel()
        if second is not None:
            second.cancel()
            await asyncio.gather(second, return_exceptions=True)
        await asyncio.gather(first, return_exceptions=True)


@pytest.mark.skipif(
    os.getenv("SYNC_TEST_POSTGRES_RESTORE") != "1",
    reason="physical restore requires explicit opt-in and an isolated PostgreSQL test database",
)
async def test_postgresql_physical_restore_preserves_outbox(deployment, tmp_path):
    if not (shutil.which("pg_dump") and shutil.which("pg_restore")):
        pytest.fail("Install pg_dump and pg_restore for the physical restore rehearsal")
    engine, sessions, config, _, _ = deployment
    gateway = config.build(sessions, snapshot_projection="tasks-v1")
    backup = tmp_path / "backup.dump"
    url = engine.url
    env = {
        **os.environ,
        "PGHOST": url.host or "",
        "PGPORT": str(url.port or 5432),
        "PGUSER": url.username or "",
        "PGPASSWORD": url.password or "",
        "PGDATABASE": url.database or "",
    }

    async def postgres_tool(*args, **streams):
        process = await asyncio.create_subprocess_exec(*args, env=env, **streams)
        try:
            assert await asyncio.wait_for(process.wait(), 30) == 0
        finally:
            if process.returncode is None:
                process.kill()
                await process.wait()

    app = FastAPI()
    app.include_router(create_sync_router(lambda: gateway))
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as http:
        with SQLiteStore(tmp_path / "device.db", client_id="device") as store:
            client = SyncClient(store, http)
            client.enqueue(
                entity="tasks",
                entity_id="1",
                operation="create",
                payload={"title": "survives"},
            )
            await client.sync_once()
            with backup.open("wb") as archive:
                await postgres_tool("pg_dump", "--format=custom", stdout=archive)

            lost = client.enqueue(
                entity="tasks",
                entity_id="2",
                operation="create",
                payload={"title": "lost"},
            )
            await client.sync_once()
            pending = client.enqueue(
                entity="tasks",
                entity_id="3",
                operation="create",
                payload={"title": "pending"},
            )
            uncertain = client.enqueue(
                entity="tasks",
                entity_id="4",
                operation="create",
                payload={"title": "uncertain"},
            )
            store.mark_dispatched([uncertain.mutation_id])

            await engine.dispose()
            with backup.open("rb") as archive:
                await postgres_tool(
                    "pg_restore",
                    "--clean",
                    "--if-exists",
                    "--exit-on-error",
                    "--dbname",
                    env["PGDATABASE"],
                    stdin=archive,
                )
            await rotate_sync_epoch(engine)

            with pytest.raises(RecoveryRequired):
                await client.sync_once()
            await client.recover(projection="tasks-v1")
            assert store.get_record("tasks", "1")["payload"] == {"title": "survives"}
            assert store.get_record("tasks", "2") is None
            assert store.recovery_potential_data_loss == (str(lost.mutation_id),)
            assert [item.mutation_id for item in store.pending(10)] == [
                pending.mutation_id
            ]
            assert (await client.sync_once()).pushed == 1
            assert store.get_record("tasks", "3")["payload"] == {"title": "pending"}
            assert store.get_record("tasks", "4") is None


@pytest.mark.parametrize("boundary", ["page", "before_promotion", "after_promotion"])
async def test_postgresql_recovery_survives_client_process_exit(
    deployment, tmp_path, boundary
):
    engine, sessions, config, _, _ = deployment
    gateway = config.build(sessions, snapshot_projection="tasks-v1")
    await gateway.apply_mutations([_mutation("1", "old")])
    device = tmp_path / "device.db"
    with SQLiteStore(device, client_id="device") as store:
        await SyncClient(store, transport=DirectTransport(gateway)).sync_once()

    await rotate_sync_epoch(engine)
    await gateway.apply_mutations([_mutation("2", "new")])
    with (
        SQLiteStore(device, client_id="device") as store,
        pytest.raises(RecoveryRequired),
    ):
        await SyncClient(store, transport=DirectTransport(gateway)).sync_once()

    script = """
import asyncio
import os
import sys
from sqlalchemy import Column, Integer, MetaData, String, Table
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sync_sdk import SQLiteStore, SyncClient
from sync_sdk.adapters.direct import DirectTransport
from sync_sdk.adapters.sqlalchemy_config import SQLAlchemyConfig

apply_page = SQLiteStore.apply_snapshot_page
promote = SQLiteStore.promote_snapshot

def interrupted_page(self, page):
    apply_page(self, page)
    if sys.argv[2] == "page":
        os._exit(23)

def interrupted_promotion(self, descriptor):
    if sys.argv[2] == "before_promotion":
        # Interrupt the SQLite transaction after it replaced the rows.
        original = self._set
        def interrupt(key, value):
            if key == "epoch":
                os._exit(23)
            original(key, value)
        self._set = interrupt
    promote(self, descriptor)
    os._exit(23)

SQLiteStore.apply_snapshot_page = interrupted_page
SQLiteStore.promote_snapshot = interrupted_promotion

async def run():
    engine = create_async_engine(os.environ["SYNC_TEST_POSTGRES_URL"])
    tasks = Table(
        "sync_snapshot_test_tasks", MetaData(),
        Column("id", Integer, primary_key=True),
        Column("title", String(200), nullable=False),
    )
    config = SQLAlchemyConfig()
    config.register_table("tasks", tasks)
    gateway = config.build(async_sessionmaker(engine), snapshot_projection="tasks-v1")
    with SQLiteStore(sys.argv[1], client_id="device") as store:
        await SyncClient(store, transport=DirectTransport(gateway)).recover(
            projection="tasks-v1", page_size=1
        )

asyncio.run(run())
"""
    worker = await asyncio.create_subprocess_exec(
        sys.executable, "-c", script, str(device), boundary
    )
    try:
        assert await asyncio.wait_for(worker.wait(), 20) == 23
    finally:
        if worker.returncode is None:
            worker.kill()
            await worker.wait()

    with SQLiteStore(device, client_id="device") as store:
        client = SyncClient(store, transport=DirectTransport(gateway))
        if boundary == "after_promotion":
            assert store.recovery_state is None
        else:
            assert store.recovery_state is not None
            assert store.cursor == 1 and store.get_record("tasks", "2") is None
            await client.recover(projection="tasks-v1", page_size=1)
        assert store.cursor == 2 and store.recovery_state is None
        assert store.get_record("tasks", "1")["payload"] == {"title": "old"}
        assert store.get_record("tasks", "2")["payload"] == {"title": "new"}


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


async def test_postgresql_epoch_recovery_completes_over_http(deployment, tmp_path):
    engine, _, config, _, _ = deployment
    gateway = config.build(
        async_sessionmaker(engine, expire_on_commit=False),
        snapshot_projection="tasks-v1",
    )
    app = FastAPI()
    app.include_router(create_sync_router(lambda: gateway))
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as http:
        with SQLiteStore(tmp_path / "device.db", client_id="device") as store:
            client = SyncClient(store, http, batch_size=1)
            client.enqueue(
                entity="tasks",
                entity_id="1",
                operation="create",
                payload={"title": "before restore"},
            )
            await client.sync_once()
            previous_epoch = store.epoch

            await rotate_sync_epoch(engine)
            with pytest.raises(RecoveryRequired, match="epoch"):
                await client.sync_once()
            assert store.recovery_state is not None
            assert store.epoch == previous_epoch

            descriptor = await client.recover(projection="tasks-v1", page_size=1)
            assert store.recovery_state is None
            assert (store.epoch, store.cursor) == (
                descriptor.epoch,
                descriptor.high_water,
            )
            assert store.get_record("tasks", "1") == {
                "payload": {"title": "before restore"},
                "version": 1,
            }

            client.enqueue(
                entity="tasks",
                entity_id="2",
                operation="create",
                payload={"title": "after recovery"},
            )
            report = await client.sync_once()
            assert report.pushed == report.pulled == 1
            assert store.get_record("tasks", "2")["version"] == 1


class _LoseFirstMutationResponse(httpx.AsyncBaseTransport):
    def __init__(self, app: FastAPI):
        self.transport = ASGITransport(app=app)
        self.lost = False

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        response = await self.transport.handle_async_request(request)
        if (
            not self.lost
            and request.method == "POST"
            and request.url.path.endswith("/mutations")
        ):
            self.lost = True
            await response.aread()
            raise httpx.ReadTimeout("response lost after commit", request=request)
        return response

    async def aclose(self) -> None:
        await self.transport.aclose()


async def test_postgresql_lost_http_response_replays_one_effect(deployment, tmp_path):
    _, sessions, config, _, tasks = deployment
    gateway = config.build(sessions)
    app = FastAPI()
    app.include_router(create_sync_router(lambda: gateway))
    path = tmp_path / "device.db"
    async with AsyncClient(
        transport=_LoseFirstMutationResponse(app), base_url="http://test"
    ) as http:
        with SQLiteStore(path, client_id="device") as store:
            client = SyncClient(store, http, clock=lambda: 0, jitter=lambda: 0)
            mutation = client.enqueue(
                entity="tasks",
                entity_id="1",
                operation="create",
                payload={"title": "once"},
            )
            assert (await client.sync_once()).retry_at is not None
            assert store.pending(1)[0].mutation_id == mutation.mutation_id

        with SQLiteStore(path, client_id="device") as store:
            await SyncClient(store, http, clock=lambda: 100).sync_once()
            assert not store.pending(1)
            assert store.results()[0].mutation_id == mutation.mutation_id

    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(tasks)) == 1
        assert await session.scalar(select(func.count()).select_from(processed)) == 1
    assert len((await gateway.get_changes(0)).changes) == 1
