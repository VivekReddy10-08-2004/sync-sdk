import json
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

    def __init__(self, descriptor, pages, *, close_error=False):
        self.descriptor = descriptor
        self.pages = {page.page_token: page for page in pages}
        self.close_error = close_error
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
        if self.close_error:
            raise RuntimeError("snapshot cleanup failed")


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
    store.quarantine(uncertain.mutation_id, reason="held before recovery")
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
    dependent = client.enqueue(
        entity="items",
        entity_id="dependent",
        operation="create",
        depends_on=[applied.mutation_id],
    )

    superseded = client.enqueue(
        entity="items", entity_id="removed", operation="create", payload={"v": 1}
    )
    store.acknowledge(
        [
            MutationResult(
                mutation_id=superseded.mutation_id,
                status="applied",
                server_version=1,
            )
        ]
    )
    removal = client.enqueue(
        entity="items",
        entity_id="removed",
        operation="delete",
        base_version=1,
    )
    store.acknowledge(
        [
            MutationResult(
                mutation_id=removal.mutation_id, status="applied", server_version=2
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
        assert store.recovery_potential_data_loss == (str(applied.mutation_id),)
        assert store.recovery_data_loss == store.recovery_potential_data_loss
        assert [mutation.mutation_id for mutation in store.pending(10)] == [
            safe.mutation_id
        ]
        assert store.blocked()[0].mutation_id == dependent.mutation_id
        assert store.blocked()[0].prerequisites == {
            applied.mutation_id: "recovery_unverified"
        }
        with pytest.raises(ValueError, match="recovery-held"):
            store.release(uncertain.mutation_id)
        assert transport.closed
    finally:
        store.close()


async def test_snapshot_revalidates_unsent_oversized_hold(tmp_path):
    store, transport = recovery_fixture(tmp_path)
    with store:
        client = SyncClient(store, transport=transport)
        mutation = client.enqueue(
            entity="items", entity_id="a", operation="create", payload={"v": "large"}
        )
        assert store._prepare_dispatch(1, lambda _: 0)[3]
        await client.recover(projection="projection-v1")
        (diagnostic,) = store.diagnostics()
        assert diagnostic.dispatch_count == 0
        assert diagnostic.last_error == "Recovery conflict: record already exists"
        with pytest.raises(ValueError, match="recovery-held"):
            store.release(mutation.mutation_id)


async def test_snapshot_preserves_ordered_unsent_edits_for_one_record(tmp_path):
    store, transport = recovery_fixture(tmp_path)
    with store:
        client = SyncClient(store, transport=transport)
        create = client.enqueue(
            entity="items", entity_id="new", operation="create", base_version=0
        )
        update = client.enqueue(
            entity="items", entity_id="new", operation="update", base_version=1
        )
        stale = client.enqueue(
            entity="items", entity_id="new", operation="update", base_version=1
        )
        await client.recover(projection="projection-v1")
        assert [item.mutation_id for item in store.pending(10)] == [
            create.mutation_id,
            update.mutation_id,
        ]
        diagnostics = {item.mutation_id: item for item in store.diagnostics()}
        assert (
            diagnostics[stale.mutation_id].last_error
            == "Recovery conflict: record version changed"
        )
        assert store.get_record("items", "new") is None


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


async def test_snapshot_over_staging_budget_preserves_replica(tmp_path, monkeypatch):
    store, transport = recovery_fixture(tmp_path)
    monkeypatch.setattr("sync_sdk.store._MAX_STAGED_SNAPSHOT_BYTES", 1)
    with store, pytest.raises(ProtocolError, match="Invalid snapshot page") as caught:
        await SyncClient(store, transport=transport).recover(projection="projection-v1")
    assert "staging byte limit" in str(caught.value.__cause__)
    with SQLiteStore(tmp_path / "local.db", client_id="device") as reopened:
        assert reopened.get_record("items", "old") is not None
        assert reopened.recovery_state is not None
        assert (
            reopened.db.execute("SELECT COUNT(*) FROM snapshot_records").fetchone()[0]
            == 0
        )


def test_existing_recovery_quarantine_migrates_to_durable_hold(tmp_path):
    path = tmp_path / "local.db"
    with SQLiteStore(path, client_id="device") as store:
        client = SyncClient(store, transport=SnapshotTransport(None, []))
        mutation = client.enqueue(entity="items", entity_id="one", operation="create")
        store.mark_dispatched([mutation.mutation_id])
        store.quarantine(
            mutation.mutation_id,
            reason="Recovery requires authoritative outcome reconciliation",
        )
        with store.db:
            store.db.execute("ALTER TABLE outbox DROP COLUMN recovery_held")
            store._set("outbox_schema", "4")
    with (
        SQLiteStore(path, client_id="device") as reopened,
        pytest.raises(ValueError, match="recovery-held"),
    ):
        reopened.release(mutation.mutation_id)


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


async def test_snapshot_staging_resumes_after_restart_without_touching_replica(
    tmp_path,
):
    store, transport = recovery_fixture(tmp_path)
    descriptor = transport.descriptor
    store.begin_snapshot(descriptor, descriptor.projection)
    store.apply_snapshot_page(transport.pages[None])
    with store.db:
        progress = json.loads(store._get("snapshot_progress"))
        del progress["bytes"]
        store._set("snapshot_progress", json.dumps(progress))
    store.close()

    with SQLiteStore(tmp_path / "local.db", client_id="device") as reopened:
        assert reopened.get_record("items", "old") is not None
        assert reopened.recovery_state is not None
        assert (
            reopened.db.execute("SELECT COUNT(*) FROM snapshot_records").fetchone()[0]
            == 1
        )
        recovered = await SyncClient(reopened, transport=transport).recover(
            projection=descriptor.projection
        )
        assert recovered.epoch == "new-epoch"
        assert reopened.get_record("items", "b") is not None
        assert reopened.recovery_state is None


async def test_snapshot_cleanup_error_never_masks_recovery_result(tmp_path):
    store, transport = recovery_fixture(tmp_path)
    transport.close_error = True
    try:
        descriptor = await SyncClient(store, transport=transport).recover(
            projection=transport.descriptor.projection
        )
        assert descriptor.epoch == "new-epoch"
    finally:
        store.close()

    store, transport = recovery_fixture(tmp_path, corrupt=True)
    transport.close_error = True
    try:
        with pytest.raises(ProtocolError, match="snapshot page"):
            await SyncClient(store, transport=transport).recover(
                projection=transport.descriptor.projection
            )
    finally:
        store.close()
