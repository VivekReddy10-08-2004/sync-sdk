import asyncio
import sqlite3
from threading import Event

import pytest

from sync_sdk import SQLiteStore, SyncClient

pytestmark = pytest.mark.asyncio


@pytest.mark.parametrize("dispatch_first", [False, True])
async def test_cancel_and_dispatch_are_mutually_exclusive(
    client, tmp_path, monkeypatch, dispatch_first
):
    reached = Event()
    proceed = Event()
    prepare = SQLiteStore._prepare_dispatch
    mark = SQLiteStore._mark_dispatched

    def pause():
        reached.set()
        assert proceed.wait(5)

    def before_claim(self, *args):
        if not dispatch_first:
            pause()
        return prepare(self, *args)

    def before_mark(self, ids):
        if dispatch_first:
            pause()
        mark(self, ids)

    monkeypatch.setattr(SQLiteStore, "_prepare_dispatch", before_claim)
    monkeypatch.setattr(SQLiteStore, "_mark_dispatched", before_mark)

    with SQLiteStore(tmp_path / "device.db", client_id="device") as store:
        sync = SyncClient(store, client, batch_size=1, max_batches=1)
        mutation = sync.enqueue(entity="task", entity_id="first", operation="create")
        cycle = asyncio.create_task(sync.sync_once())
        try:
            assert await asyncio.to_thread(reached.wait, 5)
            if dispatch_first:
                # The main and worker connections contend while the claim is open.
                store.db.execute("PRAGMA busy_timeout=0")
                with pytest.raises(sqlite3.OperationalError, match="locked"):
                    store.cancel(mutation.mutation_id)
            else:
                store.cancel(mutation.mutation_id)
        finally:
            proceed.set()
            report = await cycle

        assert report.pushed == int(dispatch_first)
        result = (await client.get("/v1/sync/changes")).raise_for_status().json()
        assert len(result["changes"]) == int(dispatch_first)


async def test_dispatch_commit_precedes_push_and_prevents_cancellation(
    client, tmp_path
):
    with SQLiteStore(tmp_path / "device.db", client_id="device") as store:

        async def request_sent(request):
            if request.method == "POST":
                (diagnostic,) = store.diagnostics()
                assert diagnostic.dispatch_count == 1
                with pytest.raises(ValueError, match="may have committed"):
                    store.cancel(diagnostic.mutation_id)

        client.event_hooks["request"].append(request_sent)
        sync = SyncClient(store, client)
        sync.enqueue(entity="task", entity_id="first", operation="create")
        assert (await sync.sync_once()).pushed == 1
