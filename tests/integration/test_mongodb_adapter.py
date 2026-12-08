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

from sync_sdk import (
    Mutation,
    MutationIdentityConflict,
    SchemaCompatibilityError,
    SnapshotUnsupported,
)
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
        with pytest.raises(SnapshotUnsupported):
            await gateway.create_snapshot("tasks-v1")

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
        for suffix in ("versions", "processed_mutations", "change_log"):
            await database.create_collection(f"sync_test_{suffix}")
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
async def test_mongodb_incomplete_legacy_metadata_is_rejected():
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
        await database["sync_test_clock"].insert_one(
            {"_id": "clock", "sequence": 0, "lock_epoch": 0}
        )
        with pytest.raises(SchemaCompatibilityError, match="incomplete legacy"):
            await config.create_collections(database)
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


@pytest.mark.skipif(
    not os.getenv("SYNC_TEST_MONGODB_URL"),
    reason="SYNC_TEST_MONGODB_URL is not configured",
)
async def test_mongodb_tenant_partitions():
    from sync_sdk import RecoveryRequired, SyncContext, TenantAuthorizationError
    from sync_sdk.adapters.mongodb import (
        initialize_mongodb_metadata,
        provision_mongodb_partition,
        rotate_mongodb_epoch,
    )

    client = AsyncMongoClient(os.environ["SYNC_TEST_MONGODB_URL"])
    database = client.get_default_database()
    if "test" not in database.name.lower():
        raise ValueError("Live adapter tests require a database name containing 'test'")
    prefix = "sync_pt_"
    config = MongoDBConfig(metadata_prefix=prefix, partitioned=True)
    config.register_collection(
        "tasks", "sync_pt_tasks", fields={"title": "title"}, tenant_field="tenant_id"
    )

    def scoped(context, entity_id="1", **options):
        return mutation(entity_id, **options).model_copy(
            update={"client_id": context.client_id}
        )

    try:
        await client.drop_database(database.name)
        await config.create_collections(database)
        with pytest.raises(SchemaCompatibilityError, match="mode is 'partitioned'"):
            await initialize_mongodb_metadata(database, metadata_prefix=prefix)
        a = SyncContext(tenant_id="acme", client_id="phone")
        b = SyncContext(tenant_id="globex", client_id="tablet")
        ref_a = await provision_mongodb_partition(database, "acme", metadata_prefix=prefix)
        assert (
            await provision_mongodb_partition(database, "acme", metadata_prefix=prefix)
            == ref_a
        )
        await provision_mongodb_partition(database, "globex", metadata_prefix=prefix)
        gateway = config.build(database)

        [ra] = await gateway.apply_mutations([scoped(a, title="acme")], context=a, layout=0)
        [rb] = await gateway.apply_mutations([scoped(b, title="globex")], context=b, layout=0)
        assert ra.status == rb.status == "applied"
        documents = await database["sync_pt_tasks"].find({}).to_list(length=None)
        assert sorted((d["_id"]["tenant_id"], d["title"]) for d in documents) == [
            ("acme", "acme"),
            ("globex", "globex"),
        ]
        page_a = await gateway.get_changes(0, context=a, layout=0)
        assert [c.payload for c in page_a.changes] == [{"title": "acme"}]
        assert page_a.partition_id == ref_a.partition_id and page_a.high_water == 1

        # Global IDs: another tenant's replay is refused without its result.
        replay = scoped(b).model_copy(update={"mutation_id": ra.mutation_id})
        with pytest.raises(MutationIdentityConflict):
            await gateway.apply_mutations([replay], context=b, layout=0)
        with pytest.raises(TenantAuthorizationError):
            await gateway.get_changes(
                0, context=SyncContext(tenant_id="nobody", client_id="x"), layout=0
            )

        # Concurrent partitions in separate stores (no shared in-process lock).
        others = [config.build(database) for _ in range(4)]
        results = await asyncio.gather(
            *(
                g.apply_mutations(
                    [scoped(ctx, str(10 + i))], context=ctx, layout=0
                )
                for i, g in enumerate(others)
                for ctx in (a, b)
            ),
            return_exceptions=True,
        )
        assert all(
            isinstance(r, Exception) and type(r).__name__ == "RetryableError"
            or (isinstance(r, list) and r[0].status == "applied")
            for r in results
        )

        # Rotation reaches every partition atomically.
        epoch = page_a.epoch
        await rotate_mongodb_epoch(database, metadata_prefix=prefix)
        with pytest.raises(RecoveryRequired) as raised:
            await gateway.apply_mutations(
                [scoped(a, "2")],
                context=a,
                epoch=epoch,
                partition=ref_a.partition_id,
                layout=1,
            )
        assert raised.value.reason == "epoch_changed"
        epochs = {
            d["epoch"]
            for d in await database[f"{prefix}partitions"].find({}).to_list(length=None)
        }
        assert len(epochs) == 1 and epoch not in epochs
    finally:
        await client.drop_database(database.name)
        await client.close()


@pytest.mark.skipif(
    not os.getenv("SYNC_TEST_MONGODB_URL"),
    reason="SYNC_TEST_MONGODB_URL is not configured",
)
async def test_mongodb_schema_compatibility_marker():
    from sync_sdk import SchemaCompatibilityError
    from sync_sdk.adapters.mongodb import (
        initialize_mongodb_metadata,
        validate_mongodb_schema,
    )

    client = AsyncMongoClient(os.environ["SYNC_TEST_MONGODB_URL"])
    database = client.get_default_database()
    if "test" not in database.name.lower():
        raise ValueError("Live adapter tests require a database name containing 'test'")
    prefix = "sync_cm_"
    marker = database[f"{prefix}schema_compatibility"]
    try:
        await client.drop_database(database.name)
        await initialize_mongodb_metadata(database, metadata_prefix=prefix)
        assert (await validate_mongodb_schema(database, metadata_prefix=prefix)) \
            .migration_state == "ready"
        epoch = (await database[f"{prefix}clock"].find_one({"_id": "clock"}))["epoch"]

        # A rerun keeps a live database ready and never replaces the epoch.
        await initialize_mongodb_metadata(database, metadata_prefix=prefix)
        assert (await marker.find_one({"_id": "schema"}))["migration_state"] == "ready"
        clock = await database[f"{prefix}clock"].find_one({"_id": "clock"})
        assert clock["epoch"] == epoch

        # An unknown schema version is refused by validation and by gateways.
        config = MongoDBConfig(metadata_prefix=prefix)
        config.register_collection("tasks", "sync_cm_tasks", fields={"title": "title"})
        gateway = config.build(database)
        await marker.update_one({"_id": "schema"}, {"$set": {"schema_version": 99}})
        with pytest.raises(SchemaCompatibilityError, match="schema 99"):
            await validate_mongodb_schema(database, metadata_prefix=prefix)
        with pytest.raises(SchemaCompatibilityError):
            await gateway.apply_mutations([mutation()])
        with pytest.raises(SchemaCompatibilityError):
            await initialize_mongodb_metadata(database, metadata_prefix=prefix)

        # An interrupted migration stays visibly incomplete until a rerun finishes.
        await marker.update_one(
            {"_id": "schema"},
            {"$set": {"schema_version": 1, "migration_state": "migrating"}},
        )
        with pytest.raises(SchemaCompatibilityError, match="migrating"):
            await gateway.apply_mutations([mutation()])
        await initialize_mongodb_metadata(database, metadata_prefix=prefix)
        [result] = await gateway.apply_mutations([mutation()])
        assert result.status == "applied"

        # A replaced unique index is reported, not repaired, and gateways stop.
        partitions = database[f"{prefix}partitions"]
        await partitions.drop_index("tenant_id_1")
        await partitions.create_index("tenant_id")
        with pytest.raises(SchemaCompatibilityError, match="unique index"):
            await initialize_mongodb_metadata(database, metadata_prefix=prefix)
        with pytest.raises(SchemaCompatibilityError, match="migrating"):
            await gateway.apply_mutations([mutation("2")])
        await partitions.drop_index("tenant_id_1")
        await initialize_mongodb_metadata(database, metadata_prefix=prefix)
        assert (await marker.find_one({"_id": "schema"}))["migration_state"] == "ready"
    finally:
        await client.drop_database(database.name)
        await client.close()
