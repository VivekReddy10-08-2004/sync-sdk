from uuid import uuid4

import httpx
from fastapi import FastAPI
from sqlalchemy import Column, MetaData, String, Table
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from sync_sdk import (
    MutationHistory,
    MutationResult,
    SQLiteStore,
    SyncClient,
)
from sync_sdk.adapters.direct import DirectTransport
from sync_sdk.adapters.http import HTTPTransport
from sync_sdk.adapters.sqlalchemy_config import SQLAlchemyConfig
from sync_sdk.integrations.fastapi import create_sync_router
from sync_sdk.models import MUTATION_FINGERPRINT_VERSION, mutation_fingerprint


async def test_authoritative_history_is_identity_bound_over_direct_and_http(tmp_path):
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'gateway.db'}")
    table = Table(
        "items",
        MetaData(),
        Column("id", String, primary_key=True),
        Column("value", String, nullable=False),
    )
    config = SQLAlchemyConfig()
    config.register_table("items", table)
    await config.create_tables(engine)
    gateway = config.build(async_sessionmaker(engine, expire_on_commit=False))
    local = SQLiteStore(tmp_path / "local.db", client_id="device")
    client = SyncClient(local, transport=DirectTransport(gateway))
    mutation = client.enqueue(
        entity="items", entity_id="1", operation="create", payload={"value": "x"}
    )
    try:
        await client.sync_once()
        fingerprint = mutation_fingerprint(mutation)
        direct = DirectTransport(gateway)
        history = await direct.mutation_history(
            mutation.mutation_id,
            client_id="device",
            fingerprint_version=MUTATION_FINGERPRINT_VERSION,
            fingerprint=fingerprint,
        )
        assert history.state == "verified_result"
        assert history.result is not None and history.epoch == local.epoch

        conflict = await direct.mutation_history(
            mutation.mutation_id,
            client_id="device",
            fingerprint_version=MUTATION_FINGERPRINT_VERSION,
            fingerprint="0" * 64,
        )
        assert conflict.state == "identity_conflict" and conflict.result is None
        missing = await direct.mutation_history(
            uuid4(),
            client_id="device",
            fingerprint_version=MUTATION_FINGERPRINT_VERSION,
            fingerprint="0" * 64,
        )
        assert missing.state == "not_found_ambiguous"

        app = FastAPI()
        app.include_router(create_sync_router(lambda: gateway))
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as http:
            over_http = await HTTPTransport(http).mutation_history(
                mutation.mutation_id,
                client_id="device",
                fingerprint_version=MUTATION_FINGERPRINT_VERSION,
                fingerprint=fingerprint,
            )
        assert over_http == history
    finally:
        local.close()
        await engine.dispose()


class HistoryTransport:
    supports_mutation_history = True

    def __init__(self, histories):
        self.histories = histories

    async def push(self, mutations):
        raise AssertionError

    async def pull(self, cursor, limit):
        raise AssertionError

    async def mutation_history(self, mutation_id, **identity):
        return self.histories[mutation_id]


async def test_reconciliation_settles_only_effects_proven_in_current_epoch(tmp_path):
    store = SQLiteStore(tmp_path / "local.db", client_id="device")
    with store.db:
        store._set("epoch", "current")
        store.db.execute(
            "INSERT INTO records VALUES (?, ?, ?, ?)",
            ("items", "present", '{"value":"x"}', 1),
        )
    present = SyncClient(store, transport=HistoryTransport({})).enqueue(
        entity="items", entity_id="present", operation="create", payload={"value": "x"}
    )
    missing = SyncClient(store, transport=HistoryTransport({})).enqueue(
        entity="items", entity_id="missing", operation="create", payload={"value": "x"}
    )
    store.mark_dispatched([present.mutation_id, missing.mutation_id])
    with store.db:
        store.db.execute(
            "UPDATE outbox SET status='quarantined' WHERE mutation_id IN (?, ?)",
            (str(present.mutation_id), str(missing.mutation_id)),
        )
    histories = {
        present.mutation_id: MutationHistory(
            state="verified_result",
            result=MutationResult(
                mutation_id=present.mutation_id, status="applied", server_version=1
            ),
            epoch="current",
        ),
        missing.mutation_id: MutationHistory(
            state="verified_result",
            result=MutationResult(
                mutation_id=missing.mutation_id, status="applied", server_version=1
            ),
            epoch="current",
        ),
    }
    client = SyncClient(store, transport=HistoryTransport(histories))
    try:
        report = await client.reconcile_uncertain()
        assert report == {"examined": 2, "settled": 1, "held": 1}
        statuses = {
            row[0]: row[1]
            for row in store.db.execute("SELECT mutation_id, status FROM outbox")
        }
        assert statuses[str(present.mutation_id)] == "applied"
        assert statuses[str(missing.mutation_id)] == "quarantined"
        assert store.recovery_data_loss == (str(missing.mutation_id),)
    finally:
        store.close()


async def test_legacy_result_without_epoch_remains_unverifiable(tmp_path):
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'gateway.db'}")
    table = Table(
        "items",
        MetaData(),
        Column("id", String, primary_key=True),
        Column("value", String, nullable=False),
    )
    config = SQLAlchemyConfig()
    config.register_table("items", table)
    await config.create_tables(engine)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    gateway = config.build(sessions)
    local = SQLiteStore(tmp_path / "local.db", client_id="device")
    client = SyncClient(local, transport=DirectTransport(gateway))
    mutation = client.enqueue(
        entity="items", entity_id="1", operation="create", payload={"value": "x"}
    )
    try:
        await client.sync_once()
        async with engine.begin() as connection:
            await connection.exec_driver_sql(
                "UPDATE sync_processed_mutations SET epoch=NULL"
            )
        history = await DirectTransport(gateway).mutation_history(
            mutation.mutation_id,
            client_id="device",
            fingerprint_version=MUTATION_FINGERPRINT_VERSION,
            fingerprint=mutation_fingerprint(mutation),
        )
        assert history.state == "history_unavailable" and history.result is None
    finally:
        local.close()
        await engine.dispose()
