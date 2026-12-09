"""Tenant-partitioned sync: isolation, identity, ordering, concurrency, restores.

Runs on SQLite, plus PostgreSQL and MySQL when ``SYNC_TEST_POSTGRES_URL`` and
``SYNC_TEST_MYSQL_URL`` are set. SQLite serializes all writers, so the tests
that prove independent partitions overlap run only on the server databases.
"""

import asyncio
import os
from datetime import UTC, datetime
from typing import Literal, Self
from uuid import UUID, uuid4

import httpx
import pytest
from fastapi import FastAPI, Header
from sqlalchemy import (
    Column,
    ForeignKeyConstraint,
    Integer,
    MetaData,
    String,
    Table,
    func,
    insert,
    select,
)
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from sync_sdk import (
    Mutation,
    RecoveryRequired,
    RetryableError,
    SQLiteStore,
    SyncClient,
    SyncContext,
    TenantAuthorizationError,
)
from sync_sdk.adapters.direct import DirectTransport
from sync_sdk.adapters.sqlalchemy import (
    initialize_sync_metadata,
    partition_changes,
    processed,
    provision_partition,
    rotate_sync_epoch,
    sync_metadata,
)
from sync_sdk.adapters.sqlalchemy_config import SQLAlchemyConfig
from sync_sdk.events import EntityEvents, EventRelay, EventRules, event_id
from sync_sdk.integrations.fastapi import create_sync_router
from sync_sdk.models import MUTATION_FINGERPRINT_VERSION, mutation_fingerprint
from sync_sdk.ports import MutationIdentityConflict, PartitioningRequired


def database_urls() -> list[str]:
    urls = ["sqlite"]
    urls.extend(
        value
        for name in ("SYNC_TEST_POSTGRES_URL", "SYNC_TEST_MYSQL_URL")
        if (value := os.getenv(name))
    )
    return urls


@pytest.fixture(
    params=database_urls(),
    ids=lambda url: make_url(
        url if url != "sqlite" else "sqlite://"
    ).get_backend_name(),
)
def database_url(request, tmp_path):
    url = request.param
    if url == "sqlite":
        return f"sqlite+aiosqlite:///{tmp_path / 'partitioned.db'}"
    if "test" not in (make_url(url).database or "").lower():
        raise ValueError("Live tests require a database name containing 'test'")
    return url


class Deployment:
    """A partitioned gateway over tenant-scoped tables in one database."""

    def __init__(self, url: str, *, max_partitions: int = 16):
        self.url = url
        self.backend = make_url(url).get_backend_name()
        self.engine = (
            create_async_engine(url, pool_size=10, max_overflow=10)
            if (self.backend != "sqlite")
            else create_async_engine(url)
        )
        self.sessions = async_sessionmaker(self.engine, expire_on_commit=False)
        self.metadata = MetaData()
        self.tasks = Table(
            "sync_pt_tasks",
            self.metadata,
            Column("tenant_id", String(64), primary_key=True),
            Column("id", Integer, primary_key=True, autoincrement=False),
            Column("title", String(200), nullable=False),
        )
        self.projects = Table(
            "sync_pt_projects",
            self.metadata,
            Column("tenant_id", String(64), primary_key=True),
            Column("id", Integer, primary_key=True, autoincrement=False),
            Column("name", String(200), nullable=False),
        )
        self.items = Table(
            "sync_pt_items",
            self.metadata,
            Column("tenant_id", String(64), primary_key=True),
            Column("id", Integer, primary_key=True, autoincrement=False),
            Column("project_id", Integer, nullable=False),
            ForeignKeyConstraint(
                ["tenant_id", "project_id"],
                ["sync_pt_projects.tenant_id", "sync_pt_projects.id"],
            ),
        )
        self.config = SQLAlchemyConfig(partitioned=True)
        for name, table in (
            ("tasks", self.tasks),
            ("projects", self.projects),
            ("items", self.items),
        ):
            self.config.register_table(name, table, tenant_column="tenant_id")
        self.max_partitions = max_partitions

    async def __aenter__(self) -> Self:
        await self.drop()
        async with self.engine.begin() as connection:
            await connection.run_sync(self.metadata.create_all)
        await initialize_sync_metadata(
            self.engine, partitioned=True, max_partitions=self.max_partitions
        )
        self.gateway = self.config.build(self.sessions)
        return self

    async def __aexit__(self, *exc) -> None:
        await self.drop()
        await self.engine.dispose()

    async def drop(self) -> None:
        async with self.engine.begin() as connection:
            await connection.run_sync(self.metadata.drop_all)
            await connection.run_sync(sync_metadata.drop_all)

    async def tenant(self, tenant_id: str) -> SyncContext:
        await provision_partition(self.engine, tenant_id)
        return SyncContext(tenant_id=tenant_id, client_id=f"{tenant_id}-device")


def mutation(
    context: SyncContext,
    entity_id: str,
    *,
    operation: Literal["create", "update", "delete"] = "create",
    base_version: int = 0,
    title: str = "task",
    entity: str = "tasks",
    payload: dict | None = None,
    mutation_id: UUID | None = None,
) -> Mutation:
    if payload is None:
        payload = {} if operation == "delete" else {"title": title}
    return Mutation(
        mutation_id=mutation_id or uuid4(),
        client_id=context.client_id,
        entity=entity,
        entity_id=entity_id,
        operation=operation,
        payload=payload,
        base_version=base_version,
        created_at=datetime.now(UTC),
    )


async def push(deployment, context, *mutations, **scope):
    scope.setdefault("layout", 0)
    return await deployment.gateway.apply_mutations(
        list(mutations), context=context, **scope
    )


async def pull(deployment, context, cursor=0, **scope):
    scope.setdefault("layout", 0)
    return await deployment.gateway.get_changes(cursor, 100, context=context, **scope)


async def test_tenants_share_entity_ids_without_sharing_records(database_url):
    async with Deployment(database_url) as d:
        a, b = await d.tenant("acme"), await d.tenant("globex")
        [ra] = await push(d, a, mutation(a, "1", title="acme task"))
        [rb] = await push(d, b, mutation(b, "1", title="globex task"))
        assert (ra.status, ra.server_version) == ("applied", 1)
        assert (rb.status, rb.server_version) == ("applied", 1)

        page_a, page_b = await pull(d, a), await pull(d, b)
        assert [c.payload["title"] for c in page_a.changes] == ["acme task"]
        assert [c.payload["title"] for c in page_b.changes] == ["globex task"]
        assert page_a.partition_id != page_b.partition_id
        assert page_a.cursor == page_b.cursor == 1
        assert page_a.layout_version == 1 and page_a.epoch == page_b.epoch

        # globex cannot touch acme's row: its update applies to its own record.
        [conflict] = await push(
            d, b, mutation(b, "1", operation="update", base_version=5, title="x")
        )
        assert conflict.status == "conflict" and conflict.server_version == 1
        [deleted] = await push(
            d, b, mutation(b, "1", operation="delete", base_version=1)
        )
        assert deleted.status == "applied"
        async with d.sessions() as session:
            rows = (
                await session.execute(select(d.tasks).order_by(d.tasks.c.tenant_id))
            ).all()
        assert [(row.tenant_id, row.title) for row in rows] == [("acme", "acme task")]


async def test_scope_comes_only_from_trusted_context(database_url):
    async with Deployment(database_url) as d:
        a = await d.tenant("acme")
        stranger = SyncContext(tenant_id="initech", client_id="initech-device")
        with pytest.raises(TenantAuthorizationError):
            await push(d, stranger, mutation(stranger, "1"))
        with pytest.raises(TenantAuthorizationError):
            await pull(d, stranger)
        with pytest.raises(TenantAuthorizationError):
            await d.gateway.apply_mutations([mutation(a, "1")], layout=0)
        spoofed = mutation(a, "1").model_copy(update={"client_id": "other-device"})
        with pytest.raises(TenantAuthorizationError):
            await push(d, a, spoofed)
        with pytest.raises(PartitioningRequired):
            await d.gateway.apply_mutations([mutation(a, "1")], context=a)

        page = await pull(d, a)
        other = await d.tenant("globex")
        page_other = await pull(d, other)
        # Claiming another tenant's partition is a scope change, not access.
        with pytest.raises(RecoveryRequired) as raised:
            await pull(d, a, partition=page_other.partition_id, layout=1)
        assert raised.value.reason == "scope_changed"
        with pytest.raises(RecoveryRequired) as raised:
            await pull(d, a, partition=page.partition_id, layout=2)
        assert raised.value.reason == "layout_changed"
        # A cursor saved without a partition cannot be reinterpreted.
        with pytest.raises(RecoveryRequired) as raised:
            await pull(d, a, cursor=3)
        assert raised.value.reason == "scope_changed"


async def test_mutation_ids_are_global_and_never_leak_results(database_url):
    async with Deployment(database_url) as d:
        a, b = await d.tenant("acme"), await d.tenant("globex")
        shared = uuid4()
        first = mutation(a, "1", mutation_id=shared)
        [applied] = await push(d, a, first)
        assert applied.status == "applied"
        # Identical retry by the same tenant returns the saved result.
        assert await push(d, a, first) == [applied]
        # The same ID from another tenant, even with identical content.
        replay = mutation(b, "1", mutation_id=shared)
        with pytest.raises(MutationIdentityConflict):
            await push(d, b, replay)
        with pytest.raises(MutationIdentityConflict):
            await push(d, a, mutation(a, "1", mutation_id=shared, title="changed"))
        async with d.sessions() as session:
            assert (
                await session.scalar(select(func.count()).select_from(processed)) == 1
            )
            assert await session.scalar(select(processed.c.tenant_id)) == "acme"
        assert (await pull(d, b)).changes == []


async def test_concurrent_duplicate_ids_across_partitions_apply_once(database_url):
    async with Deployment(database_url) as d:
        tenants = [await d.tenant(f"t{i}") for i in range(4)]
        shared = uuid4()

        async def submit(context):
            for _ in range(20):
                try:
                    return (
                        await push(
                            d, context, mutation(context, "7", mutation_id=shared)
                        )
                    )[0]
                except RetryableError:
                    await asyncio.sleep(0.01)
                except MutationIdentityConflict as error:
                    return error
            raise AssertionError("never settled")

        outcomes = await asyncio.gather(*(submit(t) for t in tenants))
        applied = [o for o in outcomes if not isinstance(o, Exception)]
        assert len(applied) == 1 and applied[0].status == "applied"
        assert sum(isinstance(o, MutationIdentityConflict) for o in outcomes) == 3
        async with d.sessions() as session:
            assert (
                await session.scalar(
                    select(func.count()).select_from(partition_changes)
                )
                == 1
            )


async def test_each_partition_feed_stays_contiguous_under_concurrency(database_url):
    async with Deployment(database_url) as d:
        tenants = [await d.tenant(f"tenant-{i}") for i in range(3)]

        async def writer(context, start):
            for n in range(start, start + 15, 3):
                while True:
                    try:
                        await push(
                            d,
                            context,
                            mutation(context, str(n)),
                            mutation(context, str(n + 1000)),
                        )
                        break
                    except RetryableError:
                        await asyncio.sleep(0.01)

        await asyncio.gather(*(writer(t, s) for t in tenants for s in range(3)))
        for context in tenants:
            page = await pull(d, context)
            assert [c.sequence for c in page.changes] == list(range(1, 31))
            assert page.high_water == 30


async def test_composite_foreign_keys_stay_inside_the_tenant(database_url):
    async with Deployment(database_url) as d:
        a, b = await d.tenant("acme"), await d.tenant("globex")
        [project] = await push(
            d, a, mutation(a, "1", entity="projects", payload={"name": "p"})
        )
        assert project.status == "applied"
        [own] = await push(
            d, a, mutation(a, "1", entity="items", payload={"project_id": 1})
        )
        assert own.status == "applied"
        [foreign] = await push(
            d, b, mutation(b, "1", entity="items", payload={"project_id": 1})
        )
        assert foreign.status == "rejected"
        assert foreign.message == "Referenced record does not exist"


def test_foreign_keys_to_tenant_tables_must_include_the_tenant():
    metadata = MetaData()
    Table(
        "parents",
        metadata,
        Column("tenant_id", String(64), primary_key=True),
        Column("id", Integer, primary_key=True),
    )
    unsafe = Table(
        "children",
        metadata,
        Column("tenant_id", String(64), primary_key=True),
        Column("id", Integer, primary_key=True),
        Column("parent_id", Integer),
        ForeignKeyConstraint(["parent_id"], ["parents.id"]),
    )
    config = SQLAlchemyConfig(partitioned=True)
    with pytest.raises(ValueError, match="must include tenant_id"):
        config.register_table("children", unsafe, tenant_column="tenant_id")
    with pytest.raises(ValueError, match="tenant_column is required"):
        config.register_table("parents", metadata.tables["parents"])
    with pytest.raises(ValueError, match="not allowed"):
        SQLAlchemyConfig().register_table(
            "parents", metadata.tables["parents"], tenant_column="tenant_id"
        )


def test_foreign_keys_map_differently_named_tenant_columns():
    metadata = MetaData()
    parents = Table(
        "account_parents",
        metadata,
        Column("account_id", String(64), primary_key=True),
        Column("id", Integer, primary_key=True),
    )
    children = Table(
        "tenant_children",
        metadata,
        Column("tenant_id", String(64), primary_key=True),
        Column("id", Integer, primary_key=True),
        Column("parent_account_id", String(64)),
        Column("parent_id", Integer),
        ForeignKeyConstraint(
            ["parent_id"],
            ["account_parents.id"],
        ),
    )
    config = SQLAlchemyConfig(partitioned=True)
    config.register_table("parents", parents, tenant_column="account_id")
    config.register_table("children", children, tenant_column="tenant_id")
    with pytest.raises(ValueError, match="must map tenant_id to account_id"):
        config.build(lambda: None)  # type: ignore[arg-type, return-value]


async def test_registry_is_explicit_bounded_and_never_reassigns(tmp_path):
    url = f"sqlite+aiosqlite:///{tmp_path / 'registry.db'}"
    async with Deployment(url, max_partitions=2) as d:
        first = await provision_partition(d.engine, "acme", partition_id="p-acme")
        assert first.partition_id == "p-acme" and first.layout_version == 1
        assert await provision_partition(d.engine, "acme") == first
        with pytest.raises(ValueError, match="different partition"):
            await provision_partition(d.engine, "acme", partition_id="p-other")
        with pytest.raises(ValueError, match="already in use"):
            await provision_partition(d.engine, "globex", partition_id="p-acme")
        await provision_partition(d.engine, "globex")
        with pytest.raises(ValueError, match="registry is full"):
            await provision_partition(d.engine, "initech")
        assert await d.gateway.store.partition_ids() == sorted(
            [
                first.partition_id,
                (await d.gateway.store.partition_for("globex")).partition_id,
            ]
        )


async def test_a_database_never_changes_mode(tmp_path):
    legacy = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'legacy.db'}")
    await initialize_sync_metadata(legacy)
    with pytest.raises(ValueError, match="only for new databases"):
        await initialize_sync_metadata(legacy, partitioned=True)
    await legacy.dispose()

    url = f"sqlite+aiosqlite:///{tmp_path / 'p.db'}"
    async with Deployment(url) as d:
        with pytest.raises(ValueError, match="initialize it with partitioned=True"):
            await initialize_sync_metadata(d.engine)
        # A single-partition gateway finds no clock row and refuses to write.
        legacy_gateway = SQLAlchemyConfig().build(d.sessions)
        with pytest.raises(RuntimeError, match="not initialized"):
            await legacy_gateway.apply_mutations([])
        # And a single-partition gateway refuses a tenant scope outright.
        with pytest.raises(TenantAuthorizationError):
            await legacy_gateway.apply_mutations(
                [], context=SyncContext(tenant_id="a", client_id="b")
            )


async def test_epoch_rotation_invalidates_every_partition(database_url):
    async with Deployment(database_url) as d:
        a, b = await d.tenant("acme"), await d.tenant("globex")
        await push(d, a, mutation(a, "1"))
        page = await pull(d, a)
        scope = {"partition": page.partition_id, "layout": 1}
        await rotate_sync_epoch(d.engine)
        with pytest.raises(RecoveryRequired) as raised:
            await push(d, a, mutation(a, "2"), epoch=page.epoch, cursor=1, **scope)
        assert raised.value.reason == "epoch_changed"
        with pytest.raises(RecoveryRequired):
            await pull(d, a, 1, epoch=page.epoch, **scope)
        fresh = await pull(d, b)
        assert fresh.epoch != page.epoch
        async with d.sessions() as session:
            assert (
                await session.scalar(
                    select(func.count()).select_from(partition_changes)
                )
                == 1
            )


async def test_change_capture_routes_by_row_tenant(database_url):
    async with Deployment(database_url) as d:
        a = await d.tenant("acme")
        capture = d.config.build_change_capture(d.sessions)
        async with d.sessions.begin() as session:
            await session.execute(
                insert(d.tasks).values(tenant_id="acme", id=1, title="existing")
            )
            await session.execute(
                insert(d.tasks).values(tenant_id="ghost", id=1, title="unrouted")
            )
        baseline = await capture.capture_once()
        assert baseline.unrouted_rows == 1 and baseline.captured_changes == 0

        async with d.sessions.begin() as session:
            await session.execute(
                insert(d.tasks).values(tenant_id="acme", id=2, title="outside")
            )
            await session.execute(
                d.tasks.delete().where(d.tasks.c.tenant_id == "acme", d.tasks.c.id == 1)
            )
        report = await capture.capture_once()
        assert report.captured_changes == 2
        page = await pull(d, a)
        assert [(c.entity_id, c.operation) for c in page.changes] == [
            ("1", "delete"),
            ("2", "create"),
        ]
        # The ghost tenant's row went to no feed; provisioning baselines it.
        ghost = await d.tenant("ghost")
        assert (await capture.capture_once()).unrouted_rows == 0
        assert (await pull(d, ghost)).changes == []

        # Gateway writes keep the capture snapshot in step: no echo.
        await push(d, a, mutation(a, "3"))
        assert (await capture.capture_once()).captured_changes == 0


async def test_partition_writes_overlap_but_one_partition_serializes(database_url):
    async with Deployment(database_url) as d:
        if d.backend == "sqlite":
            pytest.skip("SQLite has one writer per database file")
        a, b = await d.tenant("acme"), await d.tenant("globex")
        ref = await d.gateway.store.partition_for("acme")
        async with d.gateway.store.transaction(ref.partition_id, tenant_id="acme"):
            # Another partition commits while acme's lock is held...
            [result] = await asyncio.wait_for(push(d, b, mutation(b, "1")), 10)
            assert result.status == "applied"
            # ...but a second acme writer waits for it.
            blocked = asyncio.create_task(push(d, a, mutation(a, "1")))
            done, _ = await asyncio.wait({blocked}, timeout=1)
            assert not done
        [later] = await asyncio.wait_for(blocked, 10)
        assert later.status == "applied"


async def test_partition_lock_wait_is_bounded_and_rolls_back(database_url):
    async with Deployment(database_url) as d:
        if d.backend == "sqlite":
            pytest.skip("SQLite has no row locks; it uses its busy timeout")
        a, b = await d.tenant("acme"), await d.tenant("globex")
        timed = d.config.build(d.sessions, lock_wait_timeout=1)
        ref = await d.gateway.store.partition_for("acme")
        waiting = mutation(a, "1")
        async with d.gateway.store.transaction(ref.partition_id, tenant_id="acme"):
            started = asyncio.get_running_loop().time()
            with pytest.raises(RetryableError):
                await asyncio.wait_for(
                    timed.apply_mutations([waiting], context=a, layout=0), 10
                )
            assert asyncio.get_running_loop().time() - started < 5
            # Another tenant is unaffected while acme's lock is still held.
            [other] = await asyncio.wait_for(
                timed.apply_mutations([mutation(b, "1")], context=b, layout=0), 10
            )
            assert other.status == "applied"
        # The timed-out transaction left nothing behind, and its retry applies once.
        async with d.sessions() as session:
            assert await session.scalar(
                select(func.count()).select_from(processed).where(
                    processed.c.mutation_id == str(waiting.mutation_id)
                )
            ) == 0
            assert await session.scalar(
                select(func.count()).select_from(d.tasks).where(
                    d.tasks.c.tenant_id == "acme"
                )
            ) == 0
        [retried] = await timed.apply_mutations([waiting], context=a, layout=0)
        assert retried.status == "applied"
        assert [c.entity_id for c in (await pull(d, a)).changes] == ["1"]


async def test_rotation_waits_for_in_flight_partition_writes(database_url):
    async with Deployment(database_url) as d:
        if d.backend == "sqlite":
            pytest.skip("SQLite has one writer per database file")
        a = await d.tenant("acme")
        before = (await pull(d, a)).epoch
        ref = await d.gateway.store.partition_for("acme")
        async with d.gateway.store.transaction(
            ref.partition_id, tenant_id="acme"
        ) as tx:
            rotation = asyncio.create_task(rotate_sync_epoch(d.engine))
            done, _ = await asyncio.wait({rotation}, timeout=1)
            assert not done and tx.epoch == before
        assert await asyncio.wait_for(rotation, 10) != before
        with pytest.raises(RecoveryRequired):
            await push(d, a, mutation(a, "1"), epoch=before)


async def test_gateway_admission_is_bounded(tmp_path, monkeypatch):
    url = f"sqlite+aiosqlite:///{tmp_path / 'admission.db'}"
    async with Deployment(url) as d:
        a = await d.tenant("acme")
        gateway = d.config.build(d.sessions, max_concurrency=1, admission_timeout=0.05)
        ref = await gateway.store.partition_for("acme")
        original = gateway.store.partition_for
        scope_lookups = 0

        async def counted(tenant_id):
            nonlocal scope_lookups
            scope_lookups += 1
            return await original(tenant_id)

        monkeypatch.setattr(gateway.store, "partition_for", counted)
        release = asyncio.Event()

        async def hold():
            async with gateway._admit():
                await release.wait()

        holder = asyncio.create_task(hold())
        await asyncio.sleep(0)
        with pytest.raises(RetryableError) as raised:
            await gateway.apply_mutations([mutation(a, "1")], context=a, layout=0)
        assert raised.value.reason == "overloaded" and 1 <= raised.value.retry_after <= 3
        assert scope_lookups == 0
        release.set()
        await holder
        [ok] = await gateway.apply_mutations(
            [mutation(a, "1")], context=a, partition=ref.partition_id, layout=1
        )
        assert ok.status == "applied"
        assert scope_lookups == 1
        with pytest.raises(ValueError):
            d.config.build(d.sessions, max_concurrency=0)


def http_app(gateway) -> FastAPI:
    """Stands in for host authentication: a real app derives these from a token."""

    async def context(
        x_tenant: str = Header(), x_device: str = Header()
    ) -> SyncContext:
        return SyncContext(tenant_id=x_tenant, client_id=x_device)

    app = FastAPI()
    app.include_router(create_sync_router(lambda: gateway, get_context=context))
    return app


def http_client(app, tenant: str, device: str) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://gateway",
        headers={"X-Tenant": tenant, "X-Device": device},
    )


async def test_clients_sync_their_own_partition_over_http(tmp_path):
    url = f"sqlite+aiosqlite:///{tmp_path / 'http.db'}"
    async with Deployment(url) as d:
        await d.tenant("acme")
        await d.tenant("globex")
        app = http_app(d.gateway)
        async with (
            http_client(app, "acme", "phone") as acme_http,
            http_client(app, "globex", "tablet") as globex_http,
        ):
            with (
                SQLiteStore(tmp_path / "phone.db", client_id="phone") as phone_db,
                SQLiteStore(tmp_path / "tablet.db", client_id="tablet") as tablet_db,
            ):
                phone = SyncClient(phone_db, acme_http, tenant_id="acme")
                tablet = SyncClient(tablet_db, globex_http, tenant_id="globex")
                phone.enqueue(
                    entity="tasks",
                    entity_id="1",
                    operation="create",
                    payload={"title": "acme"},
                )
                tablet.enqueue(
                    entity="tasks",
                    entity_id="1",
                    operation="create",
                    payload={"title": "globex"},
                )
                assert (await phone.sync_once()).pushed == 1
                assert (await tablet.sync_once()).pushed == 1
                await phone.sync_once()
                assert phone_db.get_record("tasks", "1")["payload"] == {"title": "acme"}
                assert tablet_db.get_record("tasks", "1")["payload"] == {
                    "title": "globex"
                }
                assert phone_db.partition_id != tablet_db.partition_id
                assert phone_db.layout_version == tablet_db.layout_version == 1

            # A device that signs in as another tenant is refused before dispatch.
            async with http_client(app, "globex", "phone") as switched:
                with SQLiteStore(tmp_path / "phone.db", client_id="phone") as phone_db:
                    pending = SyncClient(phone_db, acme_http, tenant_id="acme")
                    pending.enqueue(
                        entity="tasks",
                        entity_id="2",
                        operation="create",
                        payload={"title": "pending"},
                    )
                    with pytest.raises(ValueError, match="different tenant_id"):
                        SyncClient(phone_db, switched, tenant_id="globex")
                    assert phone_db.pending_count() == 1
                    assert phone_db.get_record("tasks", "1")["payload"] == {
                        "title": "acme"
                    }

        # Unknown tenants get 403; clients that cannot send a scope get 426.
        async with http_client(app, "initech", "x") as stranger:
            response = await stranger.get("/v1/sync/changes", params={"layout": 0})
            assert response.status_code == 403
            assert (
                response.json()["detail"]["code"] == "sync.tenant_authorization_failed"
            )
        async with http_client(app, "acme", "old") as old:
            response = await old.get("/v1/sync/changes")
            assert response.status_code == 426
            response = await old.get(
                "/v1/sync/changes", params={"layout": 0, "partition": "p1"}
            )
            assert response.status_code == 422


async def test_cross_tenant_history_replay_and_feed_over_http(tmp_path):
    async with Deployment(f"sqlite+aiosqlite:///{tmp_path / 'isolation.db'}") as d:
        owner, other = await d.tenant("acme"), await d.tenant("globex")
        # Client IDs need not be globally unique across tenants.
        owner = SyncContext(tenant_id=owner.tenant_id, client_id="shared-device")
        original = mutation(owner, "1", title="tenant-private")
        app = http_app(d.gateway)
        async with (
            http_client(app, owner.tenant_id, owner.client_id) as own_http,
            http_client(app, other.tenant_id, owner.client_id) as other_http,
        ):
            query = {"layout": 0}
            body = original.model_dump(mode="json")
            first = await own_http.post("/v1/sync/mutations", params=query, json=[body])
            replay = await own_http.post(
                "/v1/sync/mutations", params=query, json=[body]
            )
            assert replay.raise_for_status().json() == first.raise_for_status().json()
            identity = {
                "mutation_id": str(original.mutation_id),
                "client_id": owner.client_id,
                "fingerprint_version": MUTATION_FINGERPRINT_VERSION,
                "fingerprint": mutation_fingerprint(
                    original, tenant_id=owner.tenant_id
                ),
            }
            history = await own_http.post(
                "/v1/sync/mutation-history", params=query, json=identity
            )
            assert history.raise_for_status().json()["state"] == "verified_result"
            denied = await other_http.post(
                "/v1/sync/mutation-history", params=query, json=identity
            )
            absent = await other_http.post(
                "/v1/sync/mutation-history",
                params=query,
                json={**identity, "mutation_id": str(uuid4())},
            )
            assert denied.raise_for_status().json() == absent.raise_for_status().json()
            assert denied.json()["state"] == "not_found_ambiguous"
            assert denied.json()["result"] is None
            collision = await other_http.post(
                "/v1/sync/mutations", params=query, json=[body]
            )
            assert collision.status_code == 409
            assert "tenant-private" not in collision.text
            feed = (
                (await own_http.get("/v1/sync/changes", params=query))
                .raise_for_status()
                .json()
            )
            assert len(feed["changes"]) == 1
            forged = await other_http.get(
                "/v1/sync/changes",
                params={"layout": 1, "partition": feed["partition_id"]},
            )
            assert forged.status_code == 409
            assert "tenant-private" not in forged.text
            assert (
                await other_http.get("/v1/sync/changes", params=query)
            ).raise_for_status().json()["changes"] == []


async def test_unknown_gateway_failure_keeps_batch_atomic_until_operator_isolates_it(
    tmp_path,
):
    url = f"sqlite+aiosqlite:///{tmp_path / 'poison.db'}"
    async with Deployment(url) as deployment:
        await deployment.tenant("acme")
        async with deployment.engine.begin() as connection:
            await connection.exec_driver_sql(
                "CREATE TRIGGER reject_custom_rule BEFORE INSERT ON sync_pt_tasks "
                "WHEN NEW.title='poison' BEGIN SELECT RAISE(ABORT, 'custom rule'); END"
            )
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(
                app=http_app(deployment.gateway), raise_app_exceptions=False
            ),
            base_url="http://gateway",
            headers={"X-Tenant": "acme", "X-Device": "phone"},
        ) as http:
            now = [100.0]
            with SQLiteStore(tmp_path / "poison-device.db", client_id="phone") as store:
                sync = SyncClient(store, http, tenant_id="acme", clock=lambda: now[0])
                valid = sync.enqueue(
                    entity="tasks",
                    entity_id="1",
                    operation="create",
                    payload={"title": "valid"},
                )
                poison = sync.enqueue(
                    entity="tasks",
                    entity_id="2",
                    operation="create",
                    payload={"title": "poison"},
                )
                for _ in range(2):
                    retry = await sync.sync_once()
                    assert retry.retry_at is not None and retry.pushed == 0
                    assert store.results() == [] and store.pending_count() == 2
                    page = await http.get("/v1/sync/changes", params={"layout": 0})
                    assert page.raise_for_status().json()["changes"] == []
                    async with deployment.sessions() as session:
                        assert (
                            await session.scalar(
                                select(func.count()).select_from(deployment.tasks)
                            )
                            == 0
                        )
                    now[0] = retry.retry_at + 1
                store.quarantine(
                    poison.mutation_id,
                    reason="operator confirmed the custom constraint",
                )
                assert (await sync.sync_once()).pushed == 1
                assert [result.mutation_id for result in store.results()] == [
                    valid.mutation_id
                ]
                assert store.summary().quarantined == 1
                assert store.uncertain_mutations(10) == [poison]


async def test_unbound_local_database_cannot_push_to_a_partition(tmp_path):
    url = f"sqlite+aiosqlite:///{tmp_path / 'unbound.db'}"
    async with Deployment(url) as d:
        await d.tenant("acme")
        async with http_client(http_app(d.gateway), "acme", "phone") as http:
            with SQLiteStore(tmp_path / "local-unbound.db", client_id="phone") as store:
                sdk = SyncClient(store, http)
                sdk.enqueue(
                    entity="tasks",
                    entity_id="1",
                    operation="create",
                    payload={"title": "ambiguous"},
                )
                with pytest.raises(TenantAuthorizationError, match="Bind the local"):
                    await sdk.sync_once()
                assert store.pending_count() == 1
        context = SyncContext(tenant_id="acme", client_id="phone")
        assert (await pull(d, context)).changes == []


async def test_direct_transport_carries_a_fixed_context(tmp_path):
    url = f"sqlite+aiosqlite:///{tmp_path / 'direct.db'}"
    async with Deployment(url) as d:
        acme = await d.tenant("acme")
        with SQLiteStore(tmp_path / "local.db", client_id=acme.client_id) as store:
            sdk = SyncClient(store, transport=DirectTransport(d.gateway, context=acme))
            sdk.enqueue(
                entity="tasks",
                entity_id="9",
                operation="create",
                payload={"title": "x"},
            )
            report = await sdk.sync_once()
            assert (report.pushed, report.pulled) == (1, 1)
            assert (
                store.partition_id
                == (await d.gateway.store.partition_for("acme")).partition_id
            )

        # A caller that sends no layout cannot remember a scope: refused.
        with pytest.raises(PartitioningRequired):
            await DirectTransport(d.gateway, context=acme).pull(0, 10)
        # A context is only accepted by a gateway that can enforce it.
        with pytest.raises(ValueError, match="cannot enforce"):
            DirectTransport(object(), context=acme)  # type: ignore[arg-type]


async def test_partition_scope_is_saved_atomically_with_the_page(tmp_path, monkeypatch):
    url = f"sqlite+aiosqlite:///{tmp_path / 'atomic.db'}"
    async with Deployment(url) as d:
        acme = await d.tenant("acme")
        await push(d, acme, mutation(acme, "1"))
        page = await pull(d, acme)
        with SQLiteStore(tmp_path / "local.db", client_id=acme.client_id) as store:
            original = store._set

            def failing(key, value):
                if key == "layout_version":
                    raise OSError("disk full")
                original(key, value)

            monkeypatch.setattr(store, "_set", failing)
            with pytest.raises(OSError):
                store.apply_page(page)
            assert store.partition_id is None and store.cursor == 0
            assert store.epoch is None and store.get_record("tasks", "1") is None
            monkeypatch.setattr(store, "_set", original)
            store.apply_page(page)
            assert store.cursor == 1 and store.layout_version == 1
            assert store.partition_id == page.partition_id


class Broker:
    def __init__(self):
        self.events = []

    async def publish(self, events):
        self.events.extend(events)


async def test_relays_publish_each_partition_independently(tmp_path):
    url = f"sqlite+aiosqlite:///{tmp_path / 'relay.db'}"
    from sync_sdk.adapters.sqlalchemy import SQLAlchemyRelayCheckpoints

    async with Deployment(url) as d:
        a, b = await d.tenant("acme"), await d.tenant("globex")
        await push(d, a, mutation(a, "1"))
        await push(d, b, mutation(b, "1"))
        rules = EventRules(
            dataset="ds", default_topic="t", entities={"tasks": EntityEvents()}
        )
        checkpoints = SQLAlchemyRelayCheckpoints(d.sessions)
        brokers = {}
        for tenant in ("acme", "globex"):
            ref = await d.gateway.store.partition_for(tenant)
            brokers[tenant] = Broker()
            relay = EventRelay(
                d.gateway.partition_feed(ref.partition_id),
                brokers[tenant],
                checkpoints,
                rules,
                name="kafka",
                partition_id=ref.partition_id,
            )
            report = await relay.relay_once()
            assert (report.published, report.cursor) == (1, 1)
            assert await checkpoints.load(relay.checkpoint_name) == 1
            [(_, envelope)] = brokers[tenant].events
            assert envelope.partition_id == ref.partition_id
            assert envelope.partition_key == f"{ref.partition_id}:tasks:1"
            assert envelope.event_id == event_id(
                "ds", 1, envelope.epoch, ref.partition_id
            )
        ids = {brokers[t].events[0][1].event_id for t in brokers}
        assert len(ids) == 2  # same sequence, different partitions
        assert await checkpoints.load("kafka") == 0  # default partition untouched

        # A relay pointed at one partition's feed with another's name stops.
        ref = await d.gateway.store.partition_for("acme")
        wrong = EventRelay(
            d.gateway.partition_feed(ref.partition_id),
            Broker(),
            checkpoints,
            rules,
            name="other",
            partition_id="default",
        )
        with pytest.raises(ValueError, match="does not match"):
            await wrong.relay_once()
        # The unscoped gateway API is not a relay source in partitioned mode.
        with pytest.raises(TenantAuthorizationError):
            await d.gateway.get_changes(0)
