import httpx
import pytest
from fastapi import FastAPI

from app.api.dependencies import get_remote_store
from app.main import app
from sync_sdk import SQLiteStore, SyncClient
from sync_sdk.adapters.http import HTTPTransport
from sync_sdk.integrations.fastapi import create_sync_router

pytestmark = pytest.mark.asyncio


def add(sync, name, text="", **options):
    return sync.enqueue(
        entity="task",
        entity_id=name,
        operation=options.pop("operation", "create"),
        payload={"title": text},
        **options,
    )


def limited_gateway(cap):
    application = FastAPI()
    application.include_router(
        create_sync_router(
            app.dependency_overrides[get_remote_store], max_request_bytes=cap
        )
    )
    return httpx.ASGITransport(app=application)


async def test_byte_limit_quarantines_unsent_mutation_and_preserves_order(
    client, tmp_path
):
    path = tmp_path / "device.db"
    sizes = []

    async def measure(request):
        if request.method == "POST":
            sizes.append(len(request.content))

    client.event_hooks["request"].append(measure)
    with SQLiteStore(path, client_id="device") as store:
        transport = HTTPTransport(client)
        sync = SyncClient(store, transport=transport, batch_size=3)
        first = add(sync, "first", 'é"\\')
        second = add(sync, "second", "🧪")
        cap = 3 + sum(len(transport._encode_mutation(item)) for item in (first, second))
        transport.max_request_bytes = cap
        large = add(sync, "large", "🧪" * 300)
        follower = add(sync, "large", "changed", operation="update", base_version=1)
        dependent = add(sync, "dependent", depends_on=[large.mutation_id])
        unrelated = add(sync, "unrelated")

        assert (await sync.sync_once()).pushed == 3
        assert len(sizes) == 2 and sizes[0] == cap and max(sizes) == cap
        assert {result.mutation_id for result in store.results()} == {
            first.mutation_id,
            second.mutation_id,
            unrelated.mutation_id,
        }

    with SQLiteStore(path, client_id="device") as store:
        diagnostics = {item.mutation_id: item for item in store.diagnostics()}
        held = diagnostics[large.mutation_id]
        assert (held.status, held.dispatch_count) == ("quarantined", 0)
        assert held.last_error.startswith("request_too_large:")
        assert diagnostics[follower.mutation_id].scheduling_state == "queued_behind"
        assert diagnostics[dependent.mutation_id].scheduling_state == "blocked"
        assert not store.uncertain_mutations(10)

        store.release(large.mutation_id)
        assert (await SyncClient(store, client).sync_once()).pushed == 3
        assert store.pending_count() == store.summary().quarantined == 0
        assert store.get_record("task", "large")["version"] == 2


async def test_http_413_splits_batches_and_drains_after_restart(client, tmp_path):
    path = tmp_path / "device.db"
    sent = []
    responses = []
    gateway = limited_gateway(420)

    async def send(request):
        if request.method == "POST":
            sent.append(request.content)
        response = await gateway.handle_async_request(request)
        if request.method == "POST":
            responses.append(response.status_code)
        return response

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(send), base_url="http://gateway"
    ) as http:
        with SQLiteStore(path, client_id="device") as store:
            sync = SyncClient(store, http, max_batches=1)
            large = add(sync, "large", "x" * 600)
            small = [add(sync, f"small-{i}") for i in range(3)]
            dependent = add(sync, "dependent", depends_on=[large.mutation_id])
            assert (await sync.sync_once()).pushed == 0
            assert responses == [413]
            assert store.pending_count() == 5

        with SQLiteStore(path, client_id="device") as store:
            sync = SyncClient(store, http, max_batches=1)
            pushed = 0
            for _ in range(8):
                pushed += (await sync.sync_once()).pushed
                if pushed == 3:
                    break
            assert pushed == 3
            assert responses.count(413) >= 3
            assert len(set(sent[:2])) == 1  # Retry uses the original wire identities.
            assert {result.mutation_id for result in store.results()} == {
                item.mutation_id for item in small
            }
            assert [item.mutation_id for item in store.uncertain_mutations(10)] == [
                large.mutation_id
            ]
            assert store.summary().quarantined == 1
            assert store.pending_count() == 1
            assert store.blocked()[0].mutation_id == dependent.mutation_id
            with pytest.raises(ValueError, match="may have committed"):
                store.cancel(large.mutation_id)


async def test_ambiguous_413_reconciles_committed_mutation_after_restart(
    client, tmp_path
):
    path = tmp_path / "device.db"
    gateway = limited_gateway(4096)
    hide_result = True

    async def send(request):
        nonlocal hide_result
        response = await gateway.handle_async_request(request)
        if request.url.path.endswith("/mutations") and hide_result:
            assert response.status_code == 200
            hide_result = False
            await response.aclose()
            return httpx.Response(413)
        return response

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(send), base_url="http://gateway"
    ) as http:
        with SQLiteStore(path, client_id="device") as store:
            sync = SyncClient(store, http)
            parent = add(sync, "parent")
            child = add(sync, "child", depends_on=[parent.mutation_id])
            assert (await sync.sync_once()).pushed == 0
            assert not store.results()
            assert store.get_record("task", "parent")["version"] == 1

        with SQLiteStore(path, client_id="device") as store:
            sync = SyncClient(store, http)
            assert (await sync.reconcile_uncertain())["settled"] == 1
            assert (await sync.sync_once()).pushed == 1
            assert [result.mutation_id for result in store.results()] == [
                parent.mutation_id,
                child.mutation_id,
            ]
            assert store.get_record("task", "parent")["version"] == 1
            assert store.pending_count() == store.summary().quarantined == 0
