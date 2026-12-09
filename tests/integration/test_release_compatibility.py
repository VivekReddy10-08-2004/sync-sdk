"""Exercise the published client against the candidate without sharing a Python import path."""

import asyncio
import os
import socket
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest
from fastapi import FastAPI, Header
from fastapi.responses import JSONResponse

from sync_sdk import SQLiteStore, SyncContext
from sync_sdk.adapters.sqlalchemy import rotate_sync_epoch
from sync_sdk.integrations.fastapi import create_sync_router
from tests.integration.test_partitioned_sync import Deployment

RELEASED_CLIENT = """
import asyncio
import sys
from importlib.metadata import version
from pathlib import Path

import httpx

from sync_sdk import RecoveryRequired, SQLiteStore, SyncClient
from sync_sdk.ports import SnapshotUnsupported

assert version("offline-sync-sdk") == "0.3.0"
url, folder = sys.argv[1:]

async def run():
    now = [100.0]
    async with httpx.AsyncClient(base_url=url, headers={"X-Tenant": "alpha"}) as http:
        with SQLiteStore(Path(folder) / "released.db", client_id="device") as store:
            client = SyncClient(store, http, tenant_id="alpha", clock=lambda: now[0], jitter=lambda: 0)
            created = client.enqueue(entity="tasks", entity_id="1", operation="create", payload={"title": "alpha"})
            retry = await client.sync_once()
            assert retry.retry_at == 107 and store.pending_count() == 1
            assert (await client.sync_once()).pushed == 0
            now[0] = retry.retry_at
            assert (await client.sync_once()).pushed == 1
            assert store.get_record("tasks", "1") == {"payload": {"title": "alpha"}, "version": 1}
            assert store.results()[0].server_version == 1

            client.enqueue(entity="tasks", entity_id="1", operation="update",
                           payload={"title": "stale"}, base_version=0)
            assert (await client.sync_once()).pushed == 1
            assert store.results()[-1].status == "conflict"
            client.enqueue(entity="tasks", entity_id="2", operation="create",
                           payload={"title": "x" * 2048})
            assert (await client.sync_once()).pushed == 0
            assert store.summary().quarantined == 1
            waiting = client.enqueue(entity="tasks", entity_id="4", operation="create",
                                     payload={"title": "waiting"}, depends_on=[created.mutation_id],
                                     not_before=500)
            client.enqueue(entity="tasks", entity_id="5", operation="create",
                           payload={"title": "dependent"}, depends_on=[waiting.mutation_id])

            result = await http.get("/v1/sync/changes", params={"layout": 0}, headers={"X-Tenant": "beta"})
            assert result.raise_for_status().json()["changes"] == []
            http.headers["X-Audit-Rotate"] = "yes"
            try:
                await client.sync_once()
            except RecoveryRequired:
                assert store.recovery_state is not None
            else:
                raise AssertionError("expected an epoch change to fence the old checkpoint")
            try:
                await client.recover(projection="tasks")
            except SnapshotUnsupported:
                pass
            else:
                raise AssertionError("SQLite cannot serve snapshots")
            store.schedule_retry(2, 140)
            assert store._get("outbox_schema") == "5"

asyncio.run(run())
"""

RELEASED_REFUSAL = """
import sys
from sync_sdk import SQLiteStore
try:
    SQLiteStore(sys.argv[1], client_id="device")
except ValueError as error:
    assert "schema 6; this SDK supports 5" in str(error)
else:
    raise AssertionError("v0.3.0 must refuse a schema 6 database")
"""

LEGACY_CLIENT = """
import asyncio
import sys
from importlib.metadata import version
from pathlib import Path

import httpx
from sync_sdk import SQLiteStore, SyncClient

assert version("offline-sync-sdk") == "0.2.0"

async def run():
    url, folder = sys.argv[1:]
    async with httpx.AsyncClient(base_url=url, headers={"X-Tenant": "alpha"}) as http:
        assert (await http.get("/v1/sync/changes")).status_code == 426
        with SQLiteStore(Path(folder) / "legacy.db", client_id="device") as store:
            client = SyncClient(store, http)
            client.enqueue(entity="tasks", entity_id="1", operation="create", payload={"title": "legacy"})
            try:
                await client.sync_once()
            except httpx.HTTPStatusError as error:
                assert error.response.status_code == 426
            else:
                raise AssertionError("unscoped legacy push must be refused")
            assert store.pending_count() == 1

asyncio.run(run())
"""


async def released_code(python, code, *args):
    process = await asyncio.create_subprocess_exec(
        python,
        "-I",
        "-c",
        code,
        *map(str, args),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=25)
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()
    assert process.returncode == 0, (stdout + stderr).decode()


async def test_published_client_wire_and_outbox_upgrade(tmp_path):
    python = os.getenv("SYNC_RELEASED_PYTHON")
    if not python:
        pytest.skip(
            "set SYNC_RELEASED_PYTHON to the isolated published 0.3.0 environment"
        )
    import uvicorn

    async with Deployment(
        f"sqlite+aiosqlite:///{tmp_path / 'gateway.db'}"
    ) as deployment:
        for tenant in ("alpha", "beta"):
            await deployment.tenant(tenant)

        async def context(x_tenant: str = Header()) -> SyncContext:
            return SyncContext(tenant_id=x_tenant, client_id="device")

        app = FastAPI()
        app.include_router(
            create_sync_router(
                lambda: deployment.gateway, get_context=context, max_request_bytes=1024
            )
        )
        lost_response = False
        rotated = False

        @app.middleware("http")
        async def intercept(request, call_next):
            nonlocal lost_response, rotated
            if request.headers.get("X-Audit-Rotate") and not rotated:
                await rotate_sync_epoch(deployment.engine)
                rotated = True
            response = await call_next(request)
            if (
                request.method == "POST"
                and response.status_code == 200
                and not lost_response
            ):
                lost_response = True
                return JSONResponse(
                    status_code=503, content={}, headers={"Retry-After": "7"}
                )
            return response

        with socket.create_server(("127.0.0.1", 0)) as listener:
            server = uvicorn.Server(
                uvicorn.Config(app, lifespan="off", log_level="warning")
            )
            serving = asyncio.create_task(server.serve(sockets=[listener]))
            try:
                async with asyncio.timeout(10):
                    while not server.started:
                        await asyncio.sleep(0.01)
                port = listener.getsockname()[1]
                if legacy_python := os.getenv("SYNC_LEGACY_PYTHON"):
                    await released_code(
                        legacy_python,
                        LEGACY_CLIENT,
                        f"http://127.0.0.1:{port}",
                        tmp_path,
                    )
                await released_code(
                    python, RELEASED_CLIENT, f"http://127.0.0.1:{port}", tmp_path
                )
            finally:
                server.should_exit = True
                await serving
        assert lost_response and rotated

    original = tmp_path / "released.db"
    upgraded = tmp_path / "upgrade-copy.db"

    def snapshot(db):
        return (
            dict(
                db.execute("SELECT key, value FROM metadata WHERE key!='outbox_schema'")
            ),
            db.execute(
                "SELECT mutation_id, status, body, result, dispatch_count FROM outbox ORDER BY position"
            ).fetchall(),
            db.execute(
                "SELECT * FROM outbox_dependencies ORDER BY mutation_id"
            ).fetchall(),
        )

    with closing(sqlite3.connect(original)) as source:
        before = snapshot(source)
        with closing(sqlite3.connect(upgraded)) as copy:
            source.backup(copy)
    with SQLiteStore(upgraded, client_id="device") as candidate:
        assert candidate._get("outbox_schema") == "6"
        assert (
            candidate.db.execute(
                "SELECT COUNT(*) FROM outbox WHERE compacted_body_sha256 IS NOT NULL"
            ).fetchone()[0]
            == 0
        )
    old_contents = Path(upgraded).read_bytes()
    await released_code(python, RELEASED_REFUSAL, upgraded)
    assert upgraded.read_bytes() == old_contents
    with closing(sqlite3.connect(upgraded)) as db:
        assert snapshot(db) == before
