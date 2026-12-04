"""Database epochs and high-water checks: restore scenarios end to end.

Each test runs a file-backed SQLite gateway that can be stopped, backed up, and
restored, so a "restore" here is the real thing: the database file goes back
to an earlier copy.
"""

import shutil
import sqlite3
from datetime import UTC, datetime
from uuid import uuid4

import httpx
import pytest
from fastapi import FastAPI
from pydantic import BaseModel
from sqlalchemy import Column, MetaData, String, Table
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from sync_sdk import (
    ChangeBatch,
    Mutation,
    MutationResult,
    RecoveryRequired,
    SQLiteStore,
    SyncClient,
    SyncGateway,
)
from sync_sdk.adapters.direct import DirectTransport
from sync_sdk.adapters.sqlalchemy import (
    initialize_sync_metadata,
    rotate_sync_epoch,
)
from sync_sdk.adapters.sqlalchemy_config import SQLAlchemyConfig
from sync_sdk.events import (
    EventRelay,
    EventRules,
    InMemoryCheckpointStore,
    event_id,
)
from sync_sdk.integrations.fastapi import create_sync_router
from sync_sdk.models import Change

RULES = EventRules(dataset="ds", default_topic="t", publish_unlisted=True)


class Server:
    """A file-backed SQLite gateway that can restart and be restored from backup."""

    def __init__(self, directory):
        self.directory = directory
        self.path = directory / "gateway.db"
        self.engine = None
        self.gateway: SyncGateway | None = None

    async def start(self) -> SyncGateway:
        self.engine = create_async_engine(f"sqlite+aiosqlite:///{self.path}")
        config = SQLAlchemyConfig()
        config.register_table(
            "items",
            Table(
                "items",
                MetaData(),
                Column("id", String(50), primary_key=True),
                Column("v", String(50), nullable=False),
            ),
        )
        await config.create_tables(self.engine)
        self.sessions = async_sessionmaker(self.engine, expire_on_commit=False)
        self.gateway = config.build(self.sessions)
        return self.gateway

    async def stop(self) -> None:
        await self.engine.dispose()

    def backup(self, name: str) -> None:
        shutil.copy(self.path, self.directory / name)

    def restore(self, name: str) -> None:
        for suffix in ("-wal", "-shm"):
            (self.directory / f"gateway.db{suffix}").unlink(missing_ok=True)
        shutil.copy(self.directory / name, self.path)

    async def epoch(self) -> str:
        return (await self.gateway.store.feed_head()).epoch


def device(tmp_path, name: str, transport) -> SyncClient:
    return SyncClient(
        SQLiteStore(tmp_path / f"{name}.db", client_id=name), transport=transport
    )


def enqueue(sdk: SyncClient, entity_id: str) -> Mutation:
    return sdk.enqueue(
        entity="items", entity_id=entity_id, operation="create", payload={"v": "x"}
    )


async def restored_history(tmp_path, *, rotate: bool):
    """Commit a0-a2, back up, commit a3-a5, sync a reader to 6, then restore.

    Returns the restarted server, the writer, and the reader. The restored
    database holds only a0-a2 (head 3); the reader's cursor is 6.
    """
    server = Server(tmp_path)
    gateway = await server.start()
    writer = device(tmp_path, "writer", DirectTransport(gateway))
    reader = device(tmp_path, "reader", DirectTransport(gateway))
    for index in range(3):
        enqueue(writer, f"a{index}")
    await writer.sync_once()
    await server.stop()
    server.backup("backup.db")
    gateway = await server.start()
    writer.transport = reader.transport = DirectTransport(gateway)
    for index in range(3, 6):
        enqueue(writer, f"a{index}")
    await writer.sync_once()
    await reader.sync_once()
    assert reader.store.cursor == 6
    await server.stop()
    server.restore("backup.db")
    gateway = await server.start()
    if rotate:
        await rotate_sync_epoch(server.engine)
    writer.transport = reader.transport = DirectTransport(gateway)
    return server, writer, reader


class Unreachable:
    """A transport that must never be called."""

    supports_epochs = True

    async def push(self, mutations, *, epoch=None, cursor=None):
        raise AssertionError("push was called while recovery is required")

    async def pull(self, cursor, limit, *, epoch=None):
        raise AssertionError("pull was called while recovery is required")


class LegacyTransport:
    """A transport written before epochs: no flag, no keyword arguments."""

    def __init__(self, gateway):
        self.gateway = gateway
        self.pushes = 0

    async def push(self, mutations: list[Mutation]) -> list[MutationResult]:
        self.pushes += 1
        return await self.gateway.apply_mutations(mutations)

    async def pull(self, cursor: int, limit: int) -> ChangeBatch:
        return await self.gateway.get_changes(cursor, limit)


# Scenario: normal server restart --------------------------------------------------


async def test_epoch_survives_restarts_and_sync_continues(tmp_path):
    server = Server(tmp_path)
    gateway = await server.start()
    epoch = await server.epoch()
    sdk = device(tmp_path, "device", DirectTransport(gateway))
    enqueue(sdk, "1")
    await sdk.sync_once()
    assert sdk.store.epoch == epoch

    for _ in range(2):
        await server.stop()
        sdk.transport = DirectTransport(await server.start())
        assert await server.epoch() == epoch
        enqueue(sdk, str(uuid4()))
        report = await sdk.sync_once()
        assert report.pushed == 1 and report.pulled == 1
    assert sdk.store.recovery_state is None
    assert sdk.store.cursor == 3
    await server.stop()


async def test_initialize_never_changes_an_existing_epoch(tmp_path):
    server = Server(tmp_path)
    await server.start()
    epoch = await server.epoch()
    await initialize_sync_metadata(server.engine)
    assert await server.epoch() == epoch
    await server.stop()


# Scenario: restore with epoch rotation ---------------------------------------------


async def test_rotated_restore_is_detected_on_pull_and_nothing_is_lost(tmp_path):
    server, _, reader = await restored_history(tmp_path, rotate=True)
    old_epoch = reader.store.epoch
    with pytest.raises(RecoveryRequired) as raised:
        await reader.sync_once()
    error = raised.value
    assert error.reason == "epoch_changed"
    assert error.client_epoch == old_epoch
    assert error.server_epoch == await server.epoch() != old_epoch

    # Never reset: cursor, epoch, and local records are exactly as before.
    store = reader.store
    assert store.cursor == 6 and store.epoch == old_epoch
    assert store.get_record("items", "a4") is not None
    assert store.recovery_state.reason == "epoch_changed"
    await server.stop()


async def test_rotated_restore_is_detected_on_push_before_anything_is_written(tmp_path):
    server, _, reader = await restored_history(tmp_path, rotate=True)
    pending = enqueue(reader, "written-offline")
    with pytest.raises(RecoveryRequired, match="epoch") as raised:
        await reader.sync_once()
    assert raised.value.reason == "epoch_changed"
    # The batch was refused under the write lock: the restored server is untouched.
    assert (await server.gateway.store.feed_head()).sequence == 3
    assert reader.store.pending_count() == 1
    assert reader.store.pending(10)[0].mutation_id == pending.mutation_id
    await server.stop()


async def test_recovery_state_persists_and_blocks_all_network_io(tmp_path):
    server, _, reader = await restored_history(tmp_path, rotate=True)
    enqueue(reader, "before")
    with pytest.raises(RecoveryRequired):
        await reader.sync_once()
    reader.store.close()
    await server.stop()

    # A restarted app reopens the store: sync stays stopped without I/O, and
    # local writes are still accepted and kept.
    with SQLiteStore(tmp_path / "reader.db", client_id="reader") as store:
        sdk = SyncClient(store, transport=Unreachable())
        enqueue(sdk, "after")
        for _ in range(2):
            with pytest.raises(RecoveryRequired) as raised:
                await sdk.sync_once()
            assert raised.value.reason == "epoch_changed"
        assert store.pending_count() == 2
        assert store.cursor == 6


# Scenario: restore without rotation ------------------------------------------------


async def test_unrotated_restore_with_cursor_ahead_is_detected_on_pull(tmp_path):
    server, _, reader = await restored_history(tmp_path, rotate=False)
    with pytest.raises(RecoveryRequired) as raised:
        await reader.sync_once()
    assert raised.value.reason == "cursor_ahead"
    assert (raised.value.cursor, raised.value.high_water) == (6, 3)
    assert reader.store.cursor == 6
    assert reader.store.recovery_state.reason == "cursor_ahead"
    await server.stop()


async def test_unrotated_restore_with_cursor_ahead_is_detected_on_push(tmp_path):
    server, _, reader = await restored_history(tmp_path, rotate=False)
    enqueue(reader, "written-offline")
    with pytest.raises(RecoveryRequired) as raised:
        await reader.sync_once()
    assert raised.value.reason == "cursor_ahead"
    assert (await server.gateway.store.feed_head()).sequence == 3
    assert reader.store.pending_count() == 1
    await server.stop()


async def test_unrotated_restore_overtaken_by_new_writes_is_not_detected(tmp_path):
    """Documented limitation: only an epoch rotation catches this case."""
    server, _, reader = await restored_history(tmp_path, rotate=False)
    other = device(tmp_path, "other", DirectTransport(server.gateway))
    for index in range(4):
        enqueue(other, f"new{index}")
    await other.sync_once()  # Sequences 4-7 are reused by the new history.

    report = await reader.sync_once()  # No error: the divergence is invisible.
    assert report.pulled == 1
    assert reader.store.cursor == 7
    assert reader.store.get_record("items", "new0") is None  # Missed.
    assert reader.store.get_record("items", "a4") is not None  # Stale.
    await server.stop()


# Atomic client persistence -------------------------------------------------------


async def test_first_page_saves_epoch_cursor_and_records_together(
    tmp_path, monkeypatch
):
    server = Server(tmp_path)
    gateway = await server.start()
    writer = device(tmp_path, "writer", DirectTransport(gateway))
    enqueue(writer, "1")
    await writer.sync_once()

    store = SQLiteStore(tmp_path / "fresh.db", client_id="fresh")
    original = store._set

    def fail_on_epoch(key, value):
        if key == "epoch":
            raise sqlite3.OperationalError("disk I/O error")
        original(key, value)

    monkeypatch.setattr(store, "_set", fail_on_epoch)
    with pytest.raises(sqlite3.OperationalError):
        store.apply_page(await gateway.get_changes(0, 10))
    assert (store.epoch, store.cursor, store.get_record("items", "1")) == (
        None,
        0,
        None,
    )

    monkeypatch.setattr(store, "_set", original)
    store.apply_page(await gateway.get_changes(0, 10))
    assert store.epoch == await server.epoch()
    assert store.cursor == 1 and store.get_record("items", "1") is not None
    store.close()
    await server.stop()


def test_page_with_cursor_beyond_its_own_high_water_is_a_protocol_error(tmp_path):
    change = Change(
        sequence=5,
        entity="items",
        entity_id="1",
        operation="create",
        payload={},
        version=1,
        created_at=datetime.now(UTC),
    )
    with SQLiteStore(tmp_path / "d.db", client_id="d") as store:
        page = ChangeBatch(
            cursor=5, has_more=False, changes=[change], epoch="e1", high_water=4
        )
        with pytest.raises(ValueError, match="checkpoint"):
            store.apply_page(page)
        assert store.recovery_state is None and store.epoch is None


# Older transports and servers ----------------------------------------------------


async def test_legacy_transport_keeps_pull_checks_but_loses_push_checks(tmp_path):
    server, _, reader = await restored_history(tmp_path, rotate=True)
    reader.transport = transport = LegacyTransport(server.gateway)
    enqueue(reader, "written-offline")
    with pytest.raises(RecoveryRequired) as raised:
        await reader.sync_once()
    # Without epochs on push, the write reached the restored database first.
    # The pull sends no epoch either, so the server's cursor check (6 > 4)
    # is what stops the client.
    assert transport.pushes == 1
    assert (await server.gateway.store.feed_head()).sequence == 4
    assert raised.value.reason == "cursor_ahead"
    await server.stop()


async def test_legacy_transport_still_detects_rotation_from_the_page_epoch(tmp_path):
    server, _, reader = await restored_history(tmp_path, rotate=True)
    other = device(tmp_path, "other", DirectTransport(server.gateway))
    for index in range(4):
        enqueue(other, f"new{index}")
    await other.sync_once()  # Head 7 overtakes the reader's cursor 6.
    reader.transport = LegacyTransport(server.gateway)
    with pytest.raises(RecoveryRequired) as raised:
        await reader.sync_once()
    # The gateway labels every page with its epoch, and the store compares it.
    assert raised.value.reason == "epoch_changed"
    assert reader.store.cursor == 6
    await server.stop()


async def test_legacy_transport_still_gets_the_server_cursor_check(tmp_path):
    server, _, reader = await restored_history(tmp_path, rotate=False)
    reader.transport = LegacyTransport(server.gateway)
    with pytest.raises(RecoveryRequired) as raised:
        await reader.sync_once()
    assert raised.value.reason == "cursor_ahead"
    await server.stop()


async def test_new_client_with_a_server_without_epochs(tmp_path):
    sent = []

    def old_server(request: httpx.Request) -> httpx.Response:
        sent.append(dict(request.url.params))
        if request.method == "POST":
            body = request.read()
            ids = [
                item["mutation_id"] for item in httpx.Response(200, content=body).json()
            ]
            return httpx.Response(
                200,
                json=[
                    {"mutation_id": i, "status": "applied", "server_version": 1}
                    for i in ids
                ],
            )
        return httpx.Response(200, json={"cursor": 0, "has_more": False, "changes": []})

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(old_server), base_url="http://old"
    ) as http:
        with SQLiteStore(tmp_path / "d.db", client_id="d") as store:
            sdk = SyncClient(store, http)
            enqueue(sdk, "1")
            report = await sdk.sync_once()
            assert report.pushed == 1
            assert store.epoch is None and store.recovery_state is None
    # The unknown parameters are harmless to an old server: it ignores them.
    assert sent == [
        {"cursor": "0", "limit": "100", "layout": "0"},
        {"cursor": "0", "layout": "0"},
        {"cursor": "0", "limit": "100", "layout": "0"},
    ]


async def test_server_that_withdraws_epochs_stops_the_client(tmp_path):
    server = Server(tmp_path)
    sdk = device(tmp_path, "device", DirectTransport(await server.start()))
    enqueue(sdk, "1")
    await sdk.sync_once()
    assert sdk.store.epoch is not None

    class OldServer:
        async def push(self, mutations):
            raise AssertionError("not reached")

        async def pull(self, cursor, limit):
            return ChangeBatch(cursor=cursor, has_more=False, changes=[])

    sdk.transport = OldServer()
    with pytest.raises(RecoveryRequired) as raised:
        await sdk.sync_once()
    assert raised.value.reason == "epoch_withdrawn"
    await server.stop()


async def test_gateway_refuses_an_epoch_it_cannot_verify(tmp_path):
    server = Server(tmp_path)
    await server.start()

    class StoreWithoutEpochs:
        """Delegates everything except the epoch capability."""

        def __init__(self, store):
            self.inner = store

        def transaction(self):
            return self.inner.transaction()

        async def get_changes(self, cursor, limit):
            return await self.inner.get_changes(cursor, limit)

        async def health_check(self):
            return True

    gateway = SyncGateway(
        StoreWithoutEpochs(server.gateway.store), server.gateway.entities
    )
    page = await gateway.get_changes(0)
    assert page.epoch is None and page.high_water is None
    with pytest.raises(RecoveryRequired) as raised:
        await gateway.get_changes(0, epoch="known-epoch")
    assert raised.value.reason == "epoch_withdrawn"
    await server.stop()


# HTTP: the wire format, old clients, and new clients ---------------------------------


def http_app(server: Server) -> FastAPI:
    application = FastAPI()
    application.include_router(create_sync_router(lambda: server.gateway))
    return application


async def test_http_client_detects_rotation_on_push_and_pull(tmp_path):
    server, _, reader = await restored_history(tmp_path, rotate=True)
    transport = httpx.ASGITransport(app=http_app(server))
    async with httpx.AsyncClient(transport=transport, base_url="http://gw") as http:
        pusher = SyncClient(reader.store, http)
        enqueue(pusher, "written-offline")
        with pytest.raises(RecoveryRequired) as raised:
            await pusher.sync_once()
        assert raised.value.reason == "epoch_changed"
        assert raised.value.server_epoch == await server.epoch()
    assert (await server.gateway.store.feed_head()).sequence == 3
    await server.stop()


async def test_old_http_client_against_new_server(tmp_path):
    class OldChangeBatch(BaseModel):  # The 0.2.0 response model.
        cursor: int
        has_more: bool
        changes: list[dict]

    server = Server(tmp_path)
    gateway = await server.start()
    writer = device(tmp_path, "writer", DirectTransport(gateway))
    enqueue(writer, "1")
    await writer.sync_once()
    transport = httpx.ASGITransport(app=http_app(server))
    async with httpx.AsyncClient(transport=transport, base_url="http://gw") as http:
        response = await http.get("/v1/sync/changes", params={"cursor": 0})
        assert response.status_code == 200
        assert OldChangeBatch.model_validate(response.json()).cursor == 1
        body = response.json()
        assert body["epoch"] == await server.epoch() and body["high_water"] == 1

        # An old client whose cursor is ahead now gets an error it stops on,
        # instead of an empty page.
        response = await http.get("/v1/sync/changes", params={"cursor": 9})
        assert response.status_code == 409
        assert response.json()["detail"]["code"] == "sync.recovery_required"
        assert response.json()["detail"]["reason"] == "cursor_ahead"

        response = await http.get("/v1/sync/changes", params={"epoch": "bad epoch!"})
        assert response.status_code == 422
    await server.stop()


async def test_unrelated_409_is_not_mistaken_for_recovery(tmp_path):
    def conflict(request):
        return httpx.Response(409, json={"detail": "duplicate"})

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(conflict), base_url="http://gw"
    ) as http:
        with SQLiteStore(tmp_path / "d.db", client_id="d") as store:
            sdk = SyncClient(store, http)
            with pytest.raises(httpx.HTTPStatusError):
                await sdk.sync_once()
            assert store.recovery_state is None


def test_recovery_error_wire_round_trip():
    error = RecoveryRequired(
        "cursor_ahead", client_epoch="e1", server_epoch="e1", cursor=9, high_water=3
    )
    copy = RecoveryRequired.from_wire(error.to_wire())
    assert copy.to_wire() == error.to_wire()
    for junk in (
        None,
        "x",
        {},
        {"code": "other"},
        {"code": RecoveryRequired.WIRE_CODE, "reason": "x"},
    ):
        assert RecoveryRequired.from_wire(junk) is None
    with pytest.raises(ValueError):
        RecoveryRequired("unknown")  # type: ignore[arg-type]


# Rotation and initialization ----------------------------------------------------------


async def test_rotation_rules(tmp_path):
    server = Server(tmp_path)
    await server.start()
    first = await server.epoch()
    second = await rotate_sync_epoch(server.engine)
    assert second != first and await server.epoch() == second
    assert (
        await rotate_sync_epoch(server.engine, epoch="restore-2026-12-02")
        == "restore-2026-12-02"
    )
    with pytest.raises(ValueError, match="differ"):
        await rotate_sync_epoch(server.engine, epoch="restore-2026-12-02")
    with pytest.raises(ValueError):
        await rotate_sync_epoch(server.engine, epoch="not valid!")
    await server.stop()
    await server.start()
    assert await server.epoch() == "restore-2026-12-02"
    await server.stop()


async def test_initialize_upgrades_sdk_tables_from_before_epochs(tmp_path):
    server = Server(tmp_path)
    await server.start()
    await server.stop()
    with sqlite3.connect(server.path) as db:  # Recreate the 0.2.0 SDK tables.
        db.execute("DROP TABLE sync_clock")
        db.execute(
            "CREATE TABLE sync_clock (id INTEGER PRIMARY KEY, sequence INTEGER NOT NULL)"
        )
        db.execute("INSERT INTO sync_clock VALUES (1, 0)")
        db.execute("ALTER TABLE sync_change_log DROP COLUMN epoch")
        db.execute(
            "ALTER TABLE sync_processed_mutations DROP COLUMN fingerprint_version"
        )
        db.execute("ALTER TABLE sync_processed_mutations DROP COLUMN fingerprint")
    await server.start()  # create_tables -> initialize_sync_metadata upgrades.
    epoch = await server.epoch()
    sdk = device(tmp_path, "device", DirectTransport(server.gateway))
    enqueue(sdk, "1")
    await sdk.sync_once()
    assert sdk.store.epoch == epoch
    with sqlite3.connect(server.path) as db:
        assert db.execute("SELECT epoch FROM sync_change_log").fetchone()[0] == epoch
        fingerprint = db.execute(
            "SELECT fingerprint_version, fingerprint FROM sync_processed_mutations"
        ).fetchone()
        assert fingerprint[0] == 1 and len(fingerprint[1]) == 64
    await server.stop()


async def test_gateway_refuses_to_serve_without_an_epoch(tmp_path):
    server = Server(tmp_path)
    gateway = await server.start()
    with sqlite3.connect(server.path) as db:
        db.execute("UPDATE sync_clock SET epoch = NULL")
    assert await gateway.health_check() is False
    sdk = device(tmp_path, "device", DirectTransport(gateway))
    enqueue(sdk, "1")
    with pytest.raises(RuntimeError, match="Sync metadata is not initialized"):
        await sdk.sync_once()
    with pytest.raises(RuntimeError, match="Sync metadata is not initialized"):
        await gateway.get_changes(0)
    assert sdk.store.pending_count() == 1
    await server.stop()


async def test_captured_outside_writes_carry_the_epoch(tmp_path):
    from sqlalchemy import insert

    server = Server(tmp_path)
    await server.start()
    config = SQLAlchemyConfig()
    table = Table(
        "items",
        MetaData(),
        Column("id", String(50), primary_key=True),
        Column("v", String(50), nullable=False),
    )
    config.register_table("items", table)
    capture = config.build_change_capture(server.sessions)
    await capture.capture_once()
    async with server.sessions() as session, session.begin():
        await session.execute(insert(table).values(id="ext", v="admin"))
    await capture.capture_once()
    page = await server.gateway.get_changes(0)
    assert [change.epoch for change in page.changes] == [await server.epoch()]
    await server.stop()


# Kafka events -----------------------------------------------------------------------------


def test_event_ids_include_the_commit_epoch():
    legacy = event_id("ds", 4)
    assert legacy == event_id("ds", 4, None)  # IDs published before epochs stay.
    assert len({legacy, event_id("ds", 4, "e1"), event_id("ds", 4, "e2")}) == 3
    assert event_id("ds", 4, "e1") == event_id("ds", 4, "e1")


class Recorder:
    def __init__(self):
        self.events = []

    async def publish(self, events):
        self.events += [envelope for _, envelope in events]


async def test_relay_ids_survive_restore_and_new_history_does_not_collide(tmp_path):
    server = Server(tmp_path)
    gateway = await server.start()
    writer = device(tmp_path, "writer", DirectTransport(gateway))
    for index in range(3):
        enqueue(writer, f"a{index}")
    await writer.sync_once()
    await server.stop()
    server.backup("backup.db")
    gateway = await server.start()
    before = Recorder()
    await EventRelay(gateway, before, InMemoryCheckpointStore(), RULES).relay_once()
    writer.transport = DirectTransport(gateway)
    enqueue(writer, "lost")
    await writer.sync_once()  # Sequence 4, published below, then lost by the restore.
    await EventRelay(gateway, before, InMemoryCheckpointStore(), RULES).relay_once()
    await server.stop()

    server.restore("backup.db")
    gateway = await server.start()
    await rotate_sync_epoch(server.engine)
    replacement = device(tmp_path, "replacement", DirectTransport(gateway))
    enqueue(replacement, "new")
    await replacement.sync_once()  # Reuses sequence 4 under the new epoch.
    after = Recorder()
    await EventRelay(gateway, after, InMemoryCheckpointStore(), RULES).relay_once()

    ids_before = {event.sequence: event.event_id for event in before.events}
    ids_after = {event.sequence: event.event_id for event in after.events}
    assert [ids_after[s] for s in (1, 2, 3)] == [ids_before[s] for s in (1, 2, 3)]
    assert ids_after[4] != ids_before[4]
    assert after.events[-1].epoch == await server.epoch()
    await server.stop()


async def test_relay_stops_when_its_checkpoint_is_ahead_of_a_restored_feed(tmp_path):
    server, _, _ = await restored_history(tmp_path, rotate=False)
    checkpoints = InMemoryCheckpointStore()
    await checkpoints.save("default", 6)  # Progress kept outside the restored database.
    relay = EventRelay(server.gateway, Recorder(), checkpoints, RULES)
    with pytest.raises(RecoveryRequired) as raised:
        await relay.run(interval=0.01, backoff_base=0.01, backoff_cap=0.01)
    assert raised.value.reason == "cursor_ahead"
    await server.stop()


async def test_running_relay_stops_on_epoch_rotation(tmp_path):
    server = Server(tmp_path)
    gateway = await server.start()
    relay = EventRelay(gateway, Recorder(), InMemoryCheckpointStore(), RULES)
    await relay.relay_once()
    assert relay.epoch == await server.epoch()
    await rotate_sync_epoch(server.engine)
    with pytest.raises(RecoveryRequired) as raised:
        await relay.relay_once()
    assert raised.value.reason == "epoch_changed"
    await server.stop()
