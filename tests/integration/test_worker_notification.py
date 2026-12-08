import asyncio
import threading
from contextlib import asynccontextmanager, suppress
from datetime import UTC, datetime
from uuid import uuid4

import pytest

from sync_sdk import (
    ChangeBatch,
    Mutation,
    MutationResult,
    QueueFull,
    SQLiteStore,
    SyncClient,
)
from sync_sdk.ports import RetryableError

pytestmark = pytest.mark.asyncio


class Transport:
    def __init__(self):
        self.pushes = asyncio.Queue()
        self.pulls = asyncio.Queue()
        self.release_pull = asyncio.Event()
        self.release_pull.set()
        self.offline = False

    async def pull(self, cursor, limit):
        self.pulls.put_nowait(None)
        await self.release_pull.wait()
        return ChangeBatch(changes=[], cursor=cursor, has_more=False)

    async def push(self, batch):
        self.pushes.put_nowait((asyncio.get_running_loop().time(), batch))
        if self.offline:
            raise RetryableError("Offline", reason="connection", retry_after=0.4)
        return [
            MutationResult(mutation_id=item.mutation_id, status="applied")
            for item in batch
        ]


class ObservedClient(SyncClient):
    def __init__(self, store, **options):
        super().__init__(store, **options)
        self.reports = asyncio.Queue()

    async def sync_once(self):
        report = await super().sync_once()
        self.reports.put_nowait(report)
        return report


@asynccontextmanager
async def running(client, *, poll_interval=30):
    worker = asyncio.create_task(client.run(poll_interval=poll_interval))
    try:
        async with asyncio.timeout(5):
            yield
    finally:
        worker.cancel()
        with suppress(asyncio.CancelledError):
            await worker


def fields(entity_id):
    return {"entity": "item", "entity_id": entity_id, "operation": "create"}


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_idle_worker_wakes_after_durable_enqueue(tmp_path, asynchronous):
    transport = Transport()
    with SQLiteStore(tmp_path / "queue.db", client_id="test") as store:
        client = ObservedClient(store, transport=transport)
        async with running(client):
            assert (await client.reports.get()).pushed == 0
            with pytest.raises(RuntimeError, match="already running"):
                await client.run()
            mutation = (
                await client.enqueue_async(**fields("one"))
                if asynchronous
                else client.enqueue(**fields("one"))
            )
            _, batch = await transport.pushes.get()
            assert [item.mutation_id for item in batch] == [mutation.mutation_id]
            assert (await client.reports.get()).pushed == 1
    with SQLiteStore(tmp_path / "queue.db", client_id="test") as store:
        assert store.results()[0].mutation_id == mutation.mutation_id


async def test_commits_during_pull_coalesce_and_keep_dependency_order(tmp_path):
    transport = Transport()
    transport.release_pull.clear()
    with SQLiteStore(tmp_path / "queue.db", client_id="test") as store:
        client = ObservedClient(store, transport=transport, batch_size=8)
        async with running(client):
            await transport.pulls.get()
            parent = await client.enqueue_async(**fields("parent"))
            children = await asyncio.gather(
                *(
                    client.enqueue_async(
                        **fields(str(index)), depends_on=[parent.mutation_id]
                    )
                    for index in range(6)
                )
            )
            assert transport.pushes.empty()
            transport.release_pull.set()
            assert (await client.reports.get()).pushed == 0
            _, parent_batch = await transport.pushes.get()
            _, children_batch = await transport.pushes.get()
            assert [item.mutation_id for item in parent_batch] == [parent.mutation_id]
            assert {item.mutation_id for item in children_batch} == {
                item.mutation_id for item in children
            }
            assert (await client.reports.get()).pushed == 7
            with pytest.raises(TimeoutError):
                async with asyncio.timeout(0.05):
                    await client.reports.get()


async def test_notifications_respect_retry_deadline(tmp_path):
    transport = Transport()
    transport.offline = True
    with SQLiteStore(tmp_path / "queue.db", client_id="test") as store:
        client = ObservedClient(store, transport=transport, jitter=lambda: 0)
        first = await client.enqueue_async(**fields("first"))
        async with running(client):
            await transport.pushes.get()
            assert (await client.reports.get()).retry_at is not None
            deadline = client._retry_deadline
            transport.offline = False
            second = await client.enqueue_async(**fields("second"))
            observed_at, batch = await transport.pushes.get()
            assert deadline is not None and observed_at >= deadline
            assert {item.mutation_id for item in batch} == {
                first.mutation_id,
                second.mutation_id,
            }
            assert (await client.reports.get()).pushed == 2


async def test_cancelled_enqueue_waiter_still_notifies_after_commit(
    tmp_path, monkeypatch
):
    original = SQLiteStore.enqueue
    submitted = threading.Event()
    allow_commit = threading.Event()

    def paused(store, *args, **kwargs):
        submitted.set()
        assert allow_commit.wait(5)
        original(store, *args, **kwargs)

    monkeypatch.setattr(SQLiteStore, "enqueue", paused)
    transport = Transport()
    with SQLiteStore(tmp_path / "queue.db", client_id="test") as store:
        client = ObservedClient(store, transport=transport)
        async with running(client):
            await client.reports.get()
            producer = asyncio.create_task(client.enqueue_async(**fields("one")))
            try:
                assert await asyncio.to_thread(submitted.wait, 5)
                producer.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await producer
                assert transport.pushes.empty()
            finally:
                allow_commit.set()
            assert (await client.reports.get()).pushed == 1
            assert len(store.results()) == 1


async def test_polling_keeps_pulling_and_detects_writes_outside_client(tmp_path):
    transport = Transport()
    with SQLiteStore(tmp_path / "queue.db", client_id="test") as store:
        client = ObservedClient(store, transport=transport)
        async with running(client, poll_interval=0.02):
            await transport.pulls.get()
            await transport.pulls.get()
            mutation = Mutation(
                mutation_id=uuid4(),
                client_id="test",
                created_at=datetime.now(UTC),
                **fields("external"),
            )
            await store.run_async("enqueue", mutation)
            _, batch = await transport.pushes.get()
            assert [item.mutation_id for item in batch] == [mutation.mutation_id]


async def test_failed_enqueue_does_not_wake_and_worker_can_restart(tmp_path):
    transport = Transport()
    with SQLiteStore(tmp_path / "queue.db", client_id="test", max_pending=1) as store:
        client = ObservedClient(store, transport=transport)
        async with running(client):
            await client.reports.get()
            await client.enqueue_async(
                **fields("deferred"), not_before=client.clock() + 60
            )
            await client.reports.get()
            with pytest.raises(QueueFull):
                await client.enqueue_async(**fields("over-limit"))
            with pytest.raises(TimeoutError):
                async with asyncio.timeout(0.05):
                    await client.reports.get()
        async with running(client):
            assert (await client.reports.get()).pushed == 0
            assert store.pending_count() == 1
