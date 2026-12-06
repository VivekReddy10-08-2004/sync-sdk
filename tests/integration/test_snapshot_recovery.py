from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from fastapi import FastAPI

from sync_sdk import (
    EntityRegistry,
    MutationResult,
    ProtocolError,
    RecoveryRequired,
    SnapshotDescriptor,
    SnapshotPage,
    SnapshotRecord,
    SnapshotUnsupported,
    SQLiteStore,
    SyncClient,
    SyncGateway,
    snapshot_checksum,
)
from sync_sdk.adapters.http import HTTPTransport
from sync_sdk.integrations.fastapi import create_sync_router


class SnapshotTransport:
    supports_snapshots = True

    def __init__(self, descriptor, pages):
        self.descriptor = descriptor
        self.pages = {page.page_token: page for page in pages}
        self.closed = False

    async def push(self, mutations):
        raise AssertionError("push called during recovery")

    async def pull(self, cursor, limit):
        raise AssertionError("pull called during recovery")

    async def create_snapshot(self, projection, **scope):
        assert projection == self.descriptor.projection
        return self.descriptor

    async def read_snapshot(self, snapshot_id, page_token, limit, **scope):
        assert snapshot_id == self.descriptor.snapshot_id
        return self.pages[page_token]

    async def close_snapshot(self, snapshot_id, **scope):
        self.closed = True


def recovery_fixture(tmp_path, *, corrupt=False):
    records = [
        SnapshotRecord(
            entity="items", entity_id="a", payload={"v": "new-a"}, version=2
        ),
        SnapshotRecord(
            entity="items", entity_id="b", payload={"v": "new-b"}, version=1
        ),
    ]
    descriptor = SnapshotDescriptor(
        snapshot_id="snapshot-1",
        epoch="new-epoch",
        high_water=7,
        projection="projection-v1",
        record_count=len(records),
        checksum=snapshot_checksum(records),
        expires_at=datetime.now(UTC) + timedelta(minutes=5),
    )
    pages = [
        SnapshotPage(
            snapshot_id=descriptor.snapshot_id,
            page_token=None,
            next_page_token="page-2",
            records=records[:1],
            checksum=("0" * 64 if corrupt else snapshot_checksum(records[:1])),
        ),
        SnapshotPage(
            snapshot_id=descriptor.snapshot_id,
            page_token="page-2",
            next_page_token=None,
            records=records[1:],
            checksum=snapshot_checksum(records[1:]),
        ),
    ]
    store = SQLiteStore(tmp_path / "local.db", client_id="device")
    with store.db:
        store.db.execute(
            "INSERT INTO records VALUES (?, ?, ?, ?)",
            ("items", "old", '{"v":"old"}', 1),
        )
        store._set("epoch", "old-epoch")
        store._set("cursor", "9")
    store.require_recovery(
        RecoveryRequired(
            "epoch_changed",
            client_epoch="old-epoch",
            server_epoch="new-epoch",
            cursor=9,
            high_water=7,
        )
    )
    transport = SnapshotTransport(descriptor, pages)
    return store, transport


async def test_snapshot_recovery_promotes_atomically_and_classifies_outbox(tmp_path):
    store, transport = recovery_fixture(tmp_path)
    client = SyncClient(store, transport=transport)
    safe = client.enqueue(
        entity="items", entity_id="safe", operation="create", payload={"v": "safe"}
    )
    uncertain = client.enqueue(
        entity="items", entity_id="uncertain", operation="create", payload={"v": "x"}
    )
    store.mark_dispatched([uncertain.mutation_id])
    missing = client.enqueue(
        entity="items", entity_id="missing", operation="update", payload={"v": "x"}
    )
    applied = client.enqueue(
        entity="items", entity_id="lost", operation="create", payload={"v": "lost"}
    )
    store.acknowledge(
        [
            MutationResult(
                mutation_id=applied.mutation_id, status="applied", server_version=1
            )
        ]
    )

    descriptor = await client.recover(projection="projection-v1", page_size=1)
    try:
        assert descriptor.epoch == "new-epoch"
        assert store.get_record("items", "old") is None
        assert store.get_record("items", "a") == {
            "payload": {"v": "new-a"},
            "version": 2,
        }
        assert (store.epoch, store.cursor, store.recovery_state) == (
            "new-epoch",
            7,
            None,
        )
        statuses = {
            row[0]: row[1]
            for row in store.db.execute("SELECT mutation_id, status FROM outbox")
        }
        assert statuses[str(safe.mutation_id)] == "pending"
        assert statuses[str(uncertain.mutation_id)] == "quarantined"
        assert statuses[str(missing.mutation_id)] == "quarantined"
        assert store.recovery_data_loss == (str(applied.mutation_id),)
        assert transport.closed
    finally:
        store.close()


async def test_corrupt_snapshot_never_changes_readable_replica(tmp_path):
    store, transport = recovery_fixture(tmp_path, corrupt=True)
    client = SyncClient(store, transport=transport)
    try:
        with pytest.raises(ProtocolError, match="snapshot page") as caught:
            await client.recover(projection="projection-v1")
        assert isinstance(caught.value.__cause__, ValueError)
        assert store.get_record("items", "old") is not None
        assert store.cursor == 9 and store.epoch == "old-epoch"
        assert store.recovery_state is not None
        assert transport.closed
    finally:
        store.close()


class StoreWithoutSnapshots:
    @asynccontextmanager
    async def transaction(self):
        yield None

    async def get_changes(self, cursor, limit):
        raise AssertionError

    async def health_check(self):
        return True


async def test_unsupported_snapshot_adapter_fails_closed_over_direct_and_http():
    gateway = SyncGateway(StoreWithoutSnapshots(), EntityRegistry([]))
    with pytest.raises(SnapshotUnsupported):
        await gateway.create_snapshot("projection-v1")

    app = FastAPI()
    app.include_router(create_sync_router(lambda: gateway))
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as http:
        transport = HTTPTransport(http)
        with pytest.raises(SnapshotUnsupported):
            await transport.create_snapshot("projection-v1")


def test_snapshot_staging_survives_restart_without_touching_replica(tmp_path):
    store, transport = recovery_fixture(tmp_path)
    descriptor = transport.descriptor
    store.begin_snapshot(descriptor, descriptor.projection)
    store.apply_snapshot_page(transport.pages[None])
    store.close()

    with SQLiteStore(tmp_path / "local.db", client_id="device") as reopened:
        assert reopened.get_record("items", "old") is not None
        assert reopened.recovery_state is not None
        assert (
            reopened.db.execute("SELECT COUNT(*) FROM snapshot_records").fetchone()[0]
            == 1
        )
