"""Run the gateway storage contract against a live MongoDB replica set."""

import asyncio
import os
from datetime import UTC, datetime
from typing import Literal
from uuid import uuid4

import pytest

pytest.importorskip("pymongo")

from pymongo import AsyncMongoClient
from pymongo.errors import PyMongoError

from sync_sdk import Mutation, MutationIdentityConflict
from sync_sdk.adapters.mongodb import MongoDBConfig


def mutation(
    entity_id: str = "1",
    *,
    operation: Literal["create", "update", "delete"] = "create",
    base_version: int = 0,
    title: str = "offline task",
) -> Mutation:
    return Mutation(
        mutation_id=uuid4(),
        client_id="mongodb-adapter-test",
        entity="tasks",
        entity_id=entity_id,
        operation=operation,
        payload={} if operation == "delete" else {"title": title},
        base_version=base_version,
        created_at=datetime.now(UTC),
    )


@pytest.mark.skipif(
    not os.getenv("SYNC_TEST_MONGODB_URL"),
    reason="SYNC_TEST_MONGODB_URL is not configured",
)
async def test_mongodb_adapter_contract():
    client = AsyncMongoClient(os.environ["SYNC_TEST_MONGODB_URL"])
    database = client.get_default_database()
    if "test" not in database.name.lower():
        raise ValueError("Live adapter tests require a database name containing 'test'")

    config = MongoDBConfig(metadata_prefix="sync_test_")
    config.register_collection(
        "tasks", "sync_adapter_test_tasks", fields={"title": "display_title"}
    )
    try:
        await client.drop_database(database.name)
        await config.create_collections(database)
        await database["sync_adapter_test_tasks"].insert_one(
            {"_id": "1", "display_title": "existing", "private_note": "keep"}
        )
        gateway = config.build(database)
        assert gateway.store.database.read_concern.level == "majority"

        create = mutation()
        repeated = await gateway.apply_mutations([create, create])
        assert repeated[0] == repeated[1]
        assert repeated[0].status == "applied"
        processed = await database["sync_test_processed_mutations"].find_one(
            {"_id": str(create.mutation_id)}
        )
        assert processed["fingerprint_version"] == 1
        assert len(processed["fingerprint"]) == 64
        with pytest.raises(MutationIdentityConflict):
            await gateway.apply_mutations(
                [create.model_copy(update={"payload": {"title": "different"}})]
            )
        document = await database["sync_adapter_test_tasks"].find_one({"_id": "1"})
        assert document["private_note"] == "keep"

        first = mutation(operation="update", base_version=1, title="first")
        second = mutation(operation="update", base_version=1, title="second")
        left, right = await asyncio.gather(
            gateway.apply_mutations([first]), gateway.apply_mutations([second])
        )
        assert sorted([left[0].status, right[0].status]) == ["applied", "conflict"]

        first_page = await gateway.get_changes(0, limit=1)
        second_page = await gateway.get_changes(first_page.cursor, limit=10)
        assert first_page.has_more
        assert [change.version for change in second_page.changes] == [2]

        deleted = await gateway.apply_mutations(
            [mutation(operation="delete", base_version=2)]
        )
        assert deleted[0].server_version == 3
        assert (
            await database["sync_adapter_test_tasks"].find_one({"_id": "1"})
            is None
        )

        original = gateway.store.bindings["tasks"]

        class FailingBinding:
            collection_name = original.collection_name

            async def write(self, database, session, item, version):
                await original.write(database, session, item, version)
                if item.entity_id == "3":
                    raise RuntimeError("Simulated MongoDB business write failure")

        gateway.store.bindings["tasks"] = FailingBinding()
        with pytest.raises(RuntimeError, match="business write"):
            await gateway.apply_mutations([mutation("2"), mutation("3")])
        assert (
            await database["sync_adapter_test_tasks"].count_documents(
                {"_id": {"$in": ["2", "3"]}}
            )
            == 0
        )
        assert len((await gateway.get_changes(0)).changes) == 3
        assert await gateway.health_check()
        growth = await gateway.store.storage_growth()
        assert growth["change_feed_entries"] == 3
        assert growth["processed_mutations"] == 4
    finally:
        await client.drop_database(database.name)
        await client.close()


@pytest.mark.skipif(
    not os.getenv("SYNC_TEST_MONGODB_URL"),
    reason="SYNC_TEST_MONGODB_URL is not configured",
)
async def test_mongodb_relay_checkpoints_only_move_forward():
    from sync_sdk.adapters.mongodb import (
        MongoDBRelayCheckpoints,
        initialize_mongodb_metadata,
        rotate_mongodb_epoch,
    )
    from sync_sdk.events import CheckpointRegression, RelayOwnershipLost

    client = AsyncMongoClient(os.environ["SYNC_TEST_MONGODB_URL"])
    database = client.get_default_database()
    if "test" not in database.name.lower():
        raise ValueError("Live adapter tests require a database name containing 'test'")
    try:
        await client.drop_database(database.name)
        await initialize_mongodb_metadata(database, metadata_prefix="sync_test_")
        checkpoints = MongoDBRelayCheckpoints(database, metadata_prefix="sync_test_")
        assert checkpoints.collection.read_concern.level == "majority"
        assert checkpoints.collection.write_concern.document == {"w": "majority"}
        assert await checkpoints.load("relay") == 0
        await checkpoints.save("relay", 4)
        await checkpoints.save("relay", 4)
        await checkpoints.save("relay", 7)
        with pytest.raises(CheckpointRegression):
            await checkpoints.save("relay", 2)
        assert await checkpoints.load("relay") == 7
        first = await checkpoints.acquire(
            "relay", "owner-a", partition_id="default", lease_seconds=0.05
        )
        assert first is not None
        assert (
            await checkpoints.acquire(
                "relay", "owner-b", partition_id="default", lease_seconds=1
            )
            is None
        )
        await asyncio.sleep(0.08)
        replacement = await checkpoints.acquire(
            "relay", "owner-b", partition_id="default", lease_seconds=1
        )
        assert replacement is not None
        assert replacement.fencing_token == first.fencing_token + 1
        with pytest.raises(RelayOwnershipLost):
            await checkpoints.save_fenced(first, 8)
        await checkpoints.save_fenced(replacement, 8)
        assert await checkpoints.load("relay") == 8

        await rotate_mongodb_epoch(database, metadata_prefix="sync_test_")
        after_restore = await checkpoints.acquire(
            "relay", "owner-c", partition_id="default", lease_seconds=1
        )
        assert after_restore is not None
        assert after_restore.database_epoch != replacement.database_epoch
        assert after_restore.fencing_token == replacement.fencing_token + 1
        with pytest.raises(RelayOwnershipLost):
            await checkpoints.validate(replacement)
    finally:
        await client.drop_database(database.name)
        await client.close()


@pytest.mark.skipif(
    not os.getenv("SYNC_TEST_MONGODB_URL"),
    reason="SYNC_TEST_MONGODB_URL is not configured",
)
async def test_mongodb_epochs_persist_rotate_and_label_changes():
    from sync_sdk import RecoveryRequired
    from sync_sdk.adapters.mongodb import (
        initialize_mongodb_metadata,
        rotate_mongodb_epoch,
    )

    client = AsyncMongoClient(os.environ["SYNC_TEST_MONGODB_URL"])
    database = client.get_default_database()
    if "test" not in database.name.lower():
        raise ValueError("Live adapter tests require a database name containing 'test'")
    config = MongoDBConfig(metadata_prefix="sync_test_")
    config.register_collection(
        "tasks", "sync_adapter_test_tasks", fields={"title": "title"}
    )
    try:
        await client.drop_database(database.name)
        # A clock document from before epochs gets one on initialization.
        await database["sync_test_clock"].insert_one(
            {"_id": "clock", "sequence": 0, "lock_epoch": 0}
        )
        await config.create_collections(database)
        gateway = config.build(database)
        first = (await gateway.store.feed_head()).epoch
        await initialize_mongodb_metadata(database, metadata_prefix="sync_test_")
        assert (await gateway.store.feed_head()).epoch == first

        await gateway.apply_mutations([mutation("1")], epoch=first, cursor=0)
        page = await gateway.get_changes(0, epoch=first)
        assert (page.epoch, page.high_water) == (first, 1)
        assert [change.epoch for change in page.changes] == [first]

        second = await rotate_mongodb_epoch(database, metadata_prefix="sync_test_")
        assert second != first
        with pytest.raises(RecoveryRequired) as raised:
            await gateway.apply_mutations([mutation("2")], epoch=first, cursor=1)
        assert raised.value.reason == "epoch_changed"
        assert (await gateway.store.feed_head()).sequence == 1
        with pytest.raises(RecoveryRequired) as raised:
            await gateway.get_changes(5)
        assert raised.value.reason == "cursor_ahead"
        with pytest.raises(ValueError, match="differ"):
            await rotate_mongodb_epoch(
                database, metadata_prefix="sync_test_", epoch=second
            )
    finally:
        await client.drop_database(database.name)
        await client.close()


@pytest.mark.skipif(
    not os.getenv("SYNC_TEST_MONGODB_URL"),
    reason="SYNC_TEST_MONGODB_URL is not configured",
)
async def test_majority_feed_survives_primary_stepdown():
    client = AsyncMongoClient(os.environ["SYNC_TEST_MONGODB_URL"])
    database = client.get_default_database()
    config = MongoDBConfig(metadata_prefix="sync_test_")
    config.register_collection(
        "tasks", "sync_adapter_test_tasks", fields={"title": "title"}
    )
    try:
        await client.drop_database(database.name)
        await config.create_collections(database)
        gateway = config.build(database)
        await gateway.apply_mutations([mutation("stepdown")])
        before = await gateway.get_changes(0)

        try:
            await client.admin.command({"replSetStepDown": 5, "force": True})
        except PyMongoError:
            pass  # The old primary normally closes this connection immediately.

        deadline = asyncio.get_running_loop().time() + 30
        while True:
            try:
                after = await gateway.get_changes(0)
                break
            except PyMongoError:
                if asyncio.get_running_loop().time() >= deadline:
                    raise
                await asyncio.sleep(0.25)
        assert after.cursor == before.cursor
        assert after.changes == before.changes
    finally:
        await client.drop_database(database.name)
        await client.close()
