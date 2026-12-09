import asyncio
import os
import random
import shutil
import ssl
import stat
import subprocess
import sys
import threading
import time
from contextlib import AsyncExitStack

import httpx
import pytest

from sync_sdk import ChangeBatch, SQLiteStore, SyncClient
from sync_sdk.adapters.http import HTTPTransport
from sync_sdk.ports import RetryableError

pytestmark = pytest.mark.asyncio


@pytest.mark.skipif(os.name != "posix", reason="POSIX permission bits")
async def test_sqlite_secures_new_files_and_respects_existing_modes(tmp_path):
    path = tmp_path / "private.db"
    old = os.umask(0)
    try:
        with SQLiteStore(path, client_id="a"):
            for suffix in ("", "-wal", "-shm", ".owner.lock"):
                assert (
                    stat.S_IMODE((tmp_path / f"{path.name}{suffix}").stat().st_mode)
                    == 0o600
                )
        path.chmod(0o640)
        with SQLiteStore(path, client_id="a"):
            assert stat.S_IMODE(path.stat().st_mode) == 0o640
    finally:
        os.umask(old)


@pytest.mark.parametrize(
    "status, error_type", [(401, httpx.HTTPStatusError), (503, RetryableError)]
)
async def test_snapshot_http_errors_omit_query_credentials(status, error_type):
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(status)),
        base_url="https://gateway.invalid",
    ) as http:
        with pytest.raises(error_type) as failure:
            await HTTPTransport(http).read_snapshot(
                "session", "sensitive-test-value", 1
            )
    assert "sensitive-test-value" not in str(failure.value)
    assert failure.value.__suppress_context__


async def test_sync_transport_does_not_forward_requests_to_redirects():
    destinations = []

    def respond(request):
        destinations.append(request.url.host)
        return httpx.Response(307, headers={"Location": "https://other.invalid/"})

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(respond),
        base_url="https://gateway.invalid",
        follow_redirects=True,
    ) as http:
        with pytest.raises(httpx.HTTPStatusError) as failure:
            await HTTPTransport(http).create_snapshot("tasks")
    assert failure.value.response.status_code == 307
    assert destinations == ["gateway.invalid"]


async def test_http_transport_requires_a_trusted_certificate(tmp_path):
    openssl = shutil.which("openssl")
    if openssl is None:
        pytest.skip("OpenSSL is required for a disposable loopback certificate")
    cert, key = tmp_path / "cert.pem", tmp_path / "key.pem"
    await asyncio.to_thread(
        subprocess.run,
        [
            openssl,
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-subj",
            "/CN=localhost",
            "-addext",
            "subjectAltName=IP:127.0.0.1",
            "-out",
            str(cert),
            "-keyout",
            str(key),
        ],
        capture_output=True,
        check=True,
    )
    server_tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_tls.load_cert_chain(cert, key)

    async def respond(reader, writer):
        await reader.readuntil(b"\r\n\r\n")
        body = (
            ChangeBatch(changes=[], cursor=0, has_more=False).model_dump_json().encode()
        )
        writer.write(
            b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n"
            + f"Content-Length: {len(body)}\r\n\r\n".encode()
            + body
        )
        await writer.drain()
        writer.close()
        await writer.wait_closed()

    async with await asyncio.start_server(
        respond, "127.0.0.1", 0, ssl=server_tls
    ) as server:
        port = server.sockets[0].getsockname()[1]
        url = f"https://127.0.0.1:{port}"
        async with httpx.AsyncClient(base_url=url, trust_env=False) as http:
            with pytest.raises(RetryableError):
                await HTTPTransport(http).pull(0, 1)
        trust = ssl.create_default_context(cafile=str(cert))
        async with httpx.AsyncClient(base_url=url, verify=trust, trust_env=False) as http:
            assert (await HTTPTransport(http).pull(0, 1)).cursor == 0


async def test_persistent_sqlite_store_has_one_process_owner(tmp_path):
    path = tmp_path / "owned.db"
    script = """
import sys
from sync_sdk import SQLiteStore, StorageOwnershipError
try:
    SQLiteStore(sys.argv[1], client_id='a')
except StorageOwnershipError:
    raise SystemExit(23)
"""
    with SQLiteStore(path, client_id="a"):
        blocked = await asyncio.to_thread(
            subprocess.run,
            [sys.executable, "-c", script, str(path)],
            env=os.environ.copy(),
            timeout=10,
            check=False,
        )
    reopened = await asyncio.to_thread(
        subprocess.run,
        [sys.executable, "-c", script, str(path)],
        env=os.environ.copy(),
        timeout=10,
        check=False,
    )
    assert blocked.returncode == 23
    assert reopened.returncode == 0


class FaultTransport(httpx.AsyncBaseTransport):
    """Forward to the actual gateway, optionally lose the committed response."""

    def __init__(
        self, gateway, *, failures=0, after_commit=False, status=None, cancel=False
    ):
        self.gateway = gateway
        self.failures = failures
        self.after_commit = after_commit
        self.status = status
        self.cancel = cancel
        self.requests = []

    async def handle_async_request(self, request):
        self.requests.append(request)
        if self.failures and not self.after_commit:
            self.failures -= 1
            if self.status:
                return httpx.Response(
                    self.status, headers={"Retry-After": "5"}, request=request
                )
            raise httpx.ConnectError("offline", request=request)
        response = await self.gateway.request(
            request.method,
            str(request.url),
            content=request.content,
            headers=request.headers,
        )
        assert response.status_code == 200, response.text
        if self.failures:
            self.failures -= 1
            if self.cancel:
                raise asyncio.CancelledError()
            raise httpx.ReadTimeout("response lost after commit", request=request)
        return response


def enqueue(sdk, entity_id="one", **kwargs):
    return sdk.enqueue(
        entity="task",
        entity_id=entity_id,
        operation=kwargs.pop("operation", "create"),
        **kwargs,
    )


async def test_offline_restart_retry_and_bounded_batches(client, tmp_path):
    path = tmp_path / "local.db"
    now = [100.0]
    transport = FaultTransport(client, failures=1)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
        with SQLiteStore(path, client_id="a") as store:
            sdk = SyncClient(
                store,
                http,
                batch_size=2,
                max_batches=1,
                clock=lambda: now[0],
                jitter=lambda: 1,
            )
            ids = [enqueue(sdk, str(i)).mutation_id for i in range(5)]
            assert (await sdk.sync_once()).retry_at == 101
            assert len(store.pending(100)) == 5
        with SQLiteStore(path, client_id="a") as store:
            sdk = SyncClient(
                store,
                http,
                batch_size=2,
                max_batches=1,
                clock=lambda: now[0],
                jitter=lambda: 1,
            )
            assert (await sdk.sync_once()).retry_at == 101
            assert len(transport.requests) == 1
            now[0] = 101
            first = await sdk.sync_once()
            assert (first.pushed, first.pulled) == (2, 2)
            await sdk.sync_once()
            await sdk.sync_once()
            assert not store.pending(100)
            assert [r.mutation_id for r in store.results()] == ids
            assert store.retry_state == (0, 0)
            assert store.get_record("task", "4")["version"] == 1
            checkpoint = store.cursor
        with SQLiteStore(path, client_id="a") as store:
            assert store.cursor == checkpoint
            assert (await SyncClient(store, http).sync_once()).pulled == 0


@pytest.mark.parametrize("seed", [0, 1])
async def test_reconnection_storm_with_virtual_time(client, seed):
    now = [100.0]
    peers = []
    async with AsyncExitStack() as resources:
        for index in range(10):
            transport = FaultTransport(client, failures=1, status=503)
            http = await resources.enter_async_context(
                httpx.AsyncClient(transport=transport, base_url="http://test")
            )
            store = resources.enter_context(
                SQLiteStore(":memory:", client_id=str(index))
            )
            rng = random.Random(seed * 100 + index)
            sdk = SyncClient(
                store,
                http,
                batch_size=2,
                clock=lambda: now[0],
                monotonic=lambda: now[0],
                jitter=rng.random,
            )
            parent = enqueue(sdk, f"{index}-parent")
            child = enqueue(sdk, f"{index}-child", depends_on=[parent.mutation_id])
            deadline = (await sdk.sync_once()).retry_at
            assert deadline is not None and 105 < deadline < 106
            assert (await sdk.sync_once()).retry_at == deadline
            assert len(transport.requests) == 1
            transport.after_commit = True
            transport.failures = 1
            peers.append((deadline, sdk, store, (parent, child)))

        for deadline, sdk, _, _ in sorted(peers, key=lambda peer: peer[0]):
            now[0] = deadline
            report = await sdk.sync_once()
            assert report.pushed == 0 and report.retry_at is not None

        now[0] = 120
        for _, sdk, store, mutations in peers:
            assert (await sdk.sync_once()).pushed == 2
            assert not store.pending(2)
            assert [result.mutation_id for result in store.results()] == [
                mutation.mutation_id for mutation in mutations
            ]
        for _, sdk, store, _ in peers:
            await sdk.sync_once()
            assert store.cursor == 20
            for _, _, _, mutations in peers:
                for mutation in mutations:
                    assert store.get_record("task", mutation.entity_id)["version"] == 1


@pytest.mark.parametrize("cancel", [False, True])
async def test_lost_acknowledgement_replays_idempotently(client, tmp_path, cancel):
    path = tmp_path / "local.db"
    transport = FaultTransport(client, failures=1, after_commit=True, cancel=cancel)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
        with SQLiteStore(path, client_id="a") as store:
            sdk = SyncClient(store, http, clock=lambda: 0)
            mutation = enqueue(sdk)
            if cancel:
                with pytest.raises(asyncio.CancelledError):
                    await sdk.sync_once()
            else:
                assert (await sdk.sync_once()).retry_at is not None
            assert store.pending(10)[0].mutation_id == mutation.mutation_id
        with SQLiteStore(path, client_id="a") as store:
            await SyncClient(store, http, clock=lambda: 100).sync_once()
            assert not store.pending(10)
            assert store.results()[0].server_version == 1
        changes = (await client.get("/v1/sync/changes")).json()["changes"]
        assert len(changes) == 1


@pytest.mark.parametrize("status", [408, 429, 503])
async def test_backoff_persists_and_respects_retry_after(client, tmp_path, status):
    now = [100.0]
    transport = FaultTransport(client, failures=4, status=status)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
        with SQLiteStore(tmp_path / "local.db", client_id="a") as store:
            sdk = SyncClient(
                store,
                http,
                backoff_base=2,
                backoff_cap=8,
                clock=lambda: now[0],
                jitter=lambda: 1,
            )
            enqueue(sdk)
            # The 5 s hint wins twice and gets up to 1 s of jitter (here 1).
            for attempt, delay in enumerate([6, 6, 8, 8], 1):
                report = await sdk.sync_once()
                assert report.retry_at == now[0] + delay
                assert store.retry_state == (attempt, report.retry_at)
                now[0] = report.retry_at
            await sdk.sync_once()
            assert store.retry_state == (0, 0)


async def test_permanent_http_failure_keeps_mutation(client, tmp_path):
    transport = FaultTransport(client, failures=1, status=401)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
        with SQLiteStore(tmp_path / "local.db", client_id="a") as store:
            sdk = SyncClient(store, http)
            enqueue(sdk)
            with pytest.raises(httpx.HTTPStatusError):
                await sdk.sync_once()
            assert len(store.pending(10)) == 1
            assert store.retry_state == (0, 0)


async def test_conflict_retained_and_delete_propagates(client, tmp_path):
    with SQLiteStore(tmp_path / "local.db", client_id="a") as store:
        sdk = SyncClient(store, client)
        enqueue(sdk, payload={"done": False})
        await sdk.sync_once()
        enqueue(sdk, operation="update", base_version=999)
        enqueue(sdk, "other")
        report = await sdk.sync_once()
        assert report.pushed == 2
        assert [r.status for r in store.results()] == ["applied", "conflict", "applied"]
        assert not store.pending(10)
        enqueue(sdk, operation="delete", base_version=1)
        await sdk.sync_once()
        assert store.get_record("task", "one") is None
        assert store.get_record("task", "other") is not None


async def test_pull_failure_resumes_committed_page(client, tmp_path):
    with SQLiteStore(tmp_path / "writer.db", client_id="writer") as writer:
        sdk = SyncClient(writer, client)
        for i in range(3):
            enqueue(sdk, str(i))
        await sdk.sync_once()
    cursors = []

    async def handle(request):
        cursors.append(int(request.url.params["cursor"]))
        if len(cursors) == 2:
            raise httpx.ReadTimeout("pull interrupted", request=request)
        return await client.get(str(request.url))

    path = tmp_path / "reader.db"
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(handle), base_url="http://test"
    ) as http:
        with SQLiteStore(path, client_id="reader") as store:
            report = await SyncClient(
                store, http, batch_size=1, clock=lambda: 0
            ).sync_once()
            assert report.pulled == 1
            checkpoint = store.cursor
        with SQLiteStore(path, client_id="reader") as store:
            report = await SyncClient(
                store, http, batch_size=1, clock=lambda: 100
            ).sync_once()
            assert report.pulled == 2
            assert cursors[1] == cursors[2] == checkpoint


async def test_process_crash_rolls_back_records_and_checkpoint(client, tmp_path):
    path = tmp_path / "local.db"
    with SQLiteStore(path, client_id="a") as store:
        sdk = SyncClient(store, client)
        mutation = enqueue(sdk)
        await client.post("/v1/sync/mutations", json=[mutation.model_dump(mode="json")])
    page = (await client.get("/v1/sync/changes")).json()
    page_path = tmp_path / "page.json"
    page_path.write_text(ChangeBatch.model_validate(page).model_dump_json())
    script = """
import os, sys
from sync_sdk import SQLiteStore, ChangeBatch
store = SQLiteStore(sys.argv[1], client_id='a')
def crash(key, value):
    os._exit(23)
store._set = crash
store.apply_page(ChangeBatch.model_validate_json(open(sys.argv[2]).read()))
"""
    result = await asyncio.to_thread(
        subprocess.run,
        [sys.executable, "-c", script, str(path), str(page_path)],
        env=os.environ.copy(),
        timeout=10,
        check=False,
    )
    assert result.returncode == 23
    with SQLiteStore(path, client_id="a") as store:
        assert store.cursor == 0
        assert store.get_record("task", "one") is None
        assert len(store.pending(10)) == 1
        await SyncClient(store, client).sync_once()
        assert store.cursor == page["cursor"]
        assert store.get_record("task", "one")["version"] == 1
        assert len((await client.get("/v1/sync/changes")).json()["changes"]) == 1


async def test_process_crashes_preserve_enqueue_and_dispatch_boundaries(tmp_path):
    path = tmp_path / "crash.db"
    async with httpx.AsyncClient() as unused_http:
        with SQLiteStore(path, client_id="a") as store:
            parent = enqueue(SyncClient(store, unused_http), "parent")

    child_id = "11111111-1111-4111-8111-111111111111"
    crash_during_enqueue = """
import os, sys
from datetime import UTC, datetime
from uuid import UUID
from sync_sdk import Mutation, SQLiteStore
store = SQLiteStore(sys.argv[1], client_id='a')
store.db.create_function('crash', 0, lambda: os._exit(31))
store.db.execute('''CREATE TEMP TRIGGER crash_dependency
BEFORE INSERT ON outbox_dependencies BEGIN SELECT crash(); END''')
item = Mutation(mutation_id=UUID(sys.argv[2]), client_id='a', entity='task',
                entity_id='child', operation='create', created_at=datetime.now(UTC))
store.enqueue(item, depends_on=[UUID(sys.argv[3])])
"""
    result = await asyncio.to_thread(
        subprocess.run,
        [
            sys.executable,
            "-c",
            crash_during_enqueue,
            str(path),
            child_id,
            str(parent.mutation_id),
        ],
        env=os.environ.copy(),
        timeout=10,
        check=False,
    )
    assert result.returncode == 31
    with SQLiteStore(path, client_id="a") as store:
        assert [item.mutation_id for item in store.pending(10)] == [parent.mutation_id]

    committed_id = "22222222-2222-4222-8222-222222222222"
    crash_after_commit = """
import os, sys
from datetime import UTC, datetime
from uuid import UUID
from sync_sdk import Mutation, SQLiteStore
store = SQLiteStore(sys.argv[1], client_id='a')
item = Mutation(mutation_id=UUID(sys.argv[2]), client_id='a', entity='task',
                entity_id='committed', operation='create', created_at=datetime.now(UTC))
store.enqueue(item)
os._exit(32)
"""
    result = await asyncio.to_thread(
        subprocess.run,
        [sys.executable, "-c", crash_after_commit, str(path), committed_id],
        env=os.environ.copy(),
        timeout=10,
        check=False,
    )
    assert result.returncode == 32

    crash_after_dispatch = """
import os, sys
from uuid import UUID
from sync_sdk import SQLiteStore
store = SQLiteStore(sys.argv[1], client_id='a')
store.mark_dispatched([UUID(sys.argv[2])])
os._exit(33)
"""
    result = await asyncio.to_thread(
        subprocess.run,
        [sys.executable, "-c", crash_after_dispatch, str(path), committed_id],
        env=os.environ.copy(),
        timeout=10,
        check=False,
    )
    assert result.returncode == 33
    with SQLiteStore(path, client_id="a") as store:
        diagnostic = next(
            item
            for item in store.diagnostics()
            if str(item.mutation_id) == committed_id
        )
        assert diagnostic.status == "pending"
        assert diagnostic.dispatch_count == 1


async def test_process_crash_during_acknowledgement_rolls_back_all_results(tmp_path):
    path = tmp_path / "ack-crash.db"
    async with httpx.AsyncClient() as unused_http:
        with SQLiteStore(path, client_id="a") as store:
            sdk = SyncClient(store, unused_http)
            first = enqueue(sdk, "first")
            second = enqueue(sdk, "second")

    script = """
import os, sys
from uuid import UUID
from sync_sdk import MutationResult, SQLiteStore
store = SQLiteStore(sys.argv[1], client_id='a')
store.db.create_function('crash', 0, lambda: os._exit(34))
store.db.execute('''CREATE TEMP TRIGGER crash_ack AFTER UPDATE OF status ON outbox
WHEN NEW.status = 'applied' BEGIN SELECT crash(); END''')
store.acknowledge([
    MutationResult(mutation_id=UUID(sys.argv[2]), status='applied', server_version=1),
    MutationResult(mutation_id=UUID(sys.argv[3]), status='applied', server_version=1),
])
"""
    result = await asyncio.to_thread(
        subprocess.run,
        [
            sys.executable,
            "-c",
            script,
            str(path),
            str(first.mutation_id),
            str(second.mutation_id),
        ],
        env=os.environ.copy(),
        timeout=10,
        check=False,
    )
    assert result.returncode == 34
    with SQLiteStore(path, client_id="a") as store:
        assert not store.results()
        assert {item.mutation_id for item in store.pending(10)} == {
            first.mutation_id,
            second.mutation_id,
        }


async def test_bad_ack_does_not_drop_outbox(client, tmp_path):
    async def handle(request):
        await client.post(
            str(request.url), content=request.content, headers=request.headers
        )
        return httpx.Response(200, json=[])

    with SQLiteStore(tmp_path / "local.db", client_id="a") as store:
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(handle), base_url="http://test"
        ) as http:
            sdk = SyncClient(store, http, clock=lambda: 0, jitter=lambda: 1)
            enqueue(sdk)
            report = await sdk.sync_once()
            assert report.retry_at is not None
            assert len(store.pending(10)) == 1
        await SyncClient(store, client, clock=lambda: 2).sync_once()
        assert store.results()[0].server_version == 1


@pytest.mark.parametrize(
    ("content", "content_type"),
    [(b"<html>login</html>", "text/html"), (b"not-json", "application/json")],
)
async def test_malformed_success_is_a_controlled_protocol_retry(
    tmp_path, content, content_type
):
    async def handle(request):
        return httpx.Response(
            200,
            content=content,
            headers={"Content-Type": content_type},
            request=request,
        )

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(handle), base_url="http://test"
    ) as http:
        with SQLiteStore(tmp_path / "local.db", client_id="a") as store:
            sdk = SyncClient(store, http, clock=lambda: 100, jitter=lambda: 1)
            enqueue(sdk)
            report = await sdk.sync_once()
            assert report.retry_at == 101
            assert store.retry_state == (1, 101)
            assert len(store.pending(10)) == 1


async def test_protocol_error_type_is_retryable_without_advancing_state(tmp_path):
    async def handle(request):
        return httpx.Response(200, json={"unexpected": True}, request=request)

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(handle), base_url="http://test"
    ) as http:
        with SQLiteStore(tmp_path / "local.db", client_id="a") as store:
            sdk = SyncClient(store, http)
            enqueue(sdk)
            report = await sdk.sync_once()
            assert report.retry_at is not None
            assert store.cursor == 0
            assert len(store.pending(10)) == 1


async def test_retry_after_is_capped_and_survives_clock_rollback(tmp_path):
    now = [100.0]
    monotonic = [10.0]

    async def overloaded(request):
        return httpx.Response(
            429,
            headers={"Retry-After": "315360000"},
            request=request,
        )

    path = tmp_path / "local.db"
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(overloaded), base_url="http://test"
    ) as http:
        with SQLiteStore(path, client_id="a", clock=lambda: now[0]) as store:
            sdk = SyncClient(
                store,
                http,
                max_retry_after=60,
                clock=lambda: now[0],
                monotonic=lambda: monotonic[0],
                jitter=lambda: 1,
            )
            enqueue(sdk)
            report = await sdk.sync_once()
            assert report.retry_at == 160
            assert report.retry_hint_capped

        now[0] = 50
        with SQLiteStore(path, client_id="a", clock=lambda: now[0]) as store:
            report = await SyncClient(
                store,
                http,
                max_retry_after=60,
                clock=lambda: now[0],
                monotonic=lambda: monotonic[0],
            ).sync_once()
            assert report.retry_at == 110
            assert report.retry_clock_adjusted
            assert store.retry_state == (1, 110)


async def test_timeout_is_classified_separately_from_connection_failure(tmp_path):
    async def timeout(request):
        raise httpx.ReadTimeout("slow gateway", request=request)

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(timeout), base_url="http://test"
    ) as http:
        with SQLiteStore(tmp_path / "local.db", client_id="a") as store:
            sdk = SyncClient(store, http, clock=lambda: 100, jitter=lambda: 1)
            enqueue(sdk)
            assert (await sdk.sync_once()).retry_at == 101
            assert store.retry_state == (1, 101)


async def test_sqlite_sync_work_does_not_block_the_event_loop(
    client, tmp_path, monkeypatch
):
    original = SQLiteStore.pending
    worker_threads = []

    def slow_pending(store, limit):
        worker_threads.append(threading.current_thread().name)
        time.sleep(0.1)
        return original(store, limit)

    monkeypatch.setattr(SQLiteStore, "pending", slow_pending)

    with SQLiteStore(tmp_path / "local.db", client_id="a") as store:
        sdk = SyncClient(store, client)
        enqueue(sdk)

        baseline_ticks = 0
        baseline_running = True

        async def baseline_ticker():
            nonlocal baseline_ticks
            while baseline_running:
                baseline_ticks += 1
                await asyncio.sleep(0.005)

        baseline_timer = asyncio.create_task(baseline_ticker())
        await asyncio.sleep(0)
        slow_pending(store, 1)
        baseline_running = False
        await baseline_timer

        ticks = 0
        running = True

        async def ticker():
            nonlocal ticks
            while running:
                ticks += 1
                await asyncio.sleep(0.005)

        timer = asyncio.create_task(ticker())
        try:
            await sdk.sync_once()
        finally:
            running = False
            await timer
        assert baseline_ticks <= 2
        assert ticks >= 10
        assert any(name.startswith("sync-sdk-sqlite") for name in worker_threads)


async def test_cancelling_waiter_does_not_cancel_running_sqlite_commit(
    client, tmp_path, monkeypatch
):
    original = SQLiteStore.acknowledge
    started = threading.Event()
    release = threading.Event()

    def slow_acknowledge(store, results):
        started.set()
        assert release.wait(timeout=5)
        return original(store, results)

    monkeypatch.setattr(SQLiteStore, "acknowledge", slow_acknowledge)
    path = tmp_path / "local.db"
    with SQLiteStore(path, client_id="a") as store:
        sdk = SyncClient(store, client)
        item = enqueue(sdk)
        task = asyncio.create_task(sdk.sync_once())
        assert await asyncio.to_thread(started.wait, 5)
        task.cancel()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
    with SQLiteStore(path, client_id="a") as store:
        assert store.results()[0].mutation_id == item.mutation_id


async def test_concurrent_async_enqueue_and_scheduler_are_serialized(client, tmp_path):
    with SQLiteStore(tmp_path / "local.db", client_id="a") as store:
        sdk = SyncClient(store, client, batch_size=25)
        producers = [
            asyncio.create_task(
                sdk.enqueue_async(
                    entity="task", entity_id=str(index), operation="create"
                )
            )
            for index in range(100)
        ]

        while any(not task.done() for task in producers) or await store.run_async(
            "pending_count"
        ):
            await sdk.sync_once()
        mutations = await asyncio.gather(*producers)

        assert len(store.results()) == 100
        assert {result.mutation_id for result in store.results()} == {
            item.mutation_id for item in mutations
        }
        growth = store.storage_growth()
        assert growth["outbox_mutations"] == 100
        assert growth["acknowledged_mutations"] == 100
        assert growth["database_bytes"] > 0


async def test_in_memory_store_is_shared_with_async_worker(client):
    with SQLiteStore(":memory:", client_id="a") as store:
        sdk = SyncClient(store, client)
        item = await sdk.enqueue_async(
            entity="task", entity_id="memory", operation="create"
        )
        assert (await sdk.sync_once()).pushed == 1
        assert store.results()[0].mutation_id == item.mutation_id


async def test_reconnect_loop_recovers_and_cancels_cleanly(client, tmp_path):
    transport = FaultTransport(client, failures=1)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
        with SQLiteStore(tmp_path / "local.db", client_id="a") as store:
            sdk = SyncClient(store, http, backoff_base=0.01, backoff_cap=0.01)
            enqueue(sdk)
            worker = asyncio.create_task(sdk.run(poll_interval=0.01))
            try:
                async with asyncio.timeout(5):
                    while store.get_record("task", "one") is None:
                        await asyncio.sleep(0.01)
            finally:
                worker.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await worker
            assert len(store.results()) == 1
            assert not store.pending(10)


async def test_invalid_page_preserves_checkpoint(client, tmp_path):
    with SQLiteStore(tmp_path / "local.db", client_id="a") as store:
        mutation = enqueue(SyncClient(store, client))
        await client.post("/v1/sync/mutations", json=[mutation.model_dump(mode="json")])
        page = ChangeBatch.model_validate((await client.get("/v1/sync/changes")).json())
        page.cursor += 1
        with pytest.raises(ValueError, match="checkpoint"):
            store.apply_page(page)
        assert store.cursor == 0
        assert store.get_record("task", "one") is None


async def test_database_identity_and_immutable_mutation_ids(tmp_path):
    path = tmp_path / "local.db"
    async with httpx.AsyncClient() as http:
        with SQLiteStore(path, client_id="a") as store:
            mutation = enqueue(SyncClient(store, http))
            store.enqueue(mutation)
            assert len(store.pending(10)) == 1
            mutation.payload = {"changed": True}
            with pytest.raises(ValueError, match="reuse"):
                store.enqueue(mutation)
    with pytest.raises(ValueError, match="different client_id"):
        SQLiteStore(path, client_id="b")


async def test_dependent_mutations_keep_fifo_order_in_batch(client, tmp_path):
    with SQLiteStore(tmp_path / "local.db", client_id="a") as store:
        sdk = SyncClient(store, client)
        enqueue(sdk, base_version=0)
        enqueue(sdk, operation="update", base_version=1, payload={"done": True})
        enqueue(sdk, operation="delete", base_version=2)
        report = await sdk.sync_once()
        assert (report.pushed, report.pulled) == (3, 3)
        assert [r.server_version for r in store.results()] == [1, 2, 3]
        assert all(r.status == "applied" for r in store.results())
        assert store.get_record("task", "one") is None
