import asyncio
import hashlib
import random
import sqlite3
from datetime import UTC, datetime
from uuid import uuid4

import httpx
import pytest

from sync_sdk import (
    ForeignKey,
    Mutation,
    MutationHistory,
    MutationResult,
    QueueFull,
    SchedulingPolicy,
    SQLiteStore,
    SyncClient,
)
from sync_sdk.scheduling import QueueItem, select_batch
from sync_sdk.store import OutboxIntegrityError

pytestmark = pytest.mark.asyncio


def mutation(entity_id="one", client_id="a", **kwargs):
    return Mutation(
        mutation_id=kwargs.pop("mutation_id", uuid4()),
        client_id=client_id,
        entity=kwargs.pop("entity", "task"),
        entity_id=entity_id,
        operation=kwargs.pop("operation", "create"),
        created_at=datetime.now(UTC),
        **kwargs,
    )


def result(item, status="applied"):
    return MutationResult(mutation_id=item.mutation_id, status=status)


def ids(mutations):
    return [item.mutation_id for item in mutations]


async def test_legacy_outbox_is_migrated_in_place(tmp_path):
    path = tmp_path / "legacy.db"
    legacy = mutation()
    with sqlite3.connect(path) as db:
        # The 0.2.0 schema, exactly as SQLiteStore created it.
        db.executescript("""
            CREATE TABLE metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE outbox (
                position INTEGER PRIMARY KEY AUTOINCREMENT,
                mutation_id TEXT UNIQUE NOT NULL, body TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending', result TEXT
            );
            CREATE TABLE records (
                entity TEXT NOT NULL, entity_id TEXT NOT NULL,
                payload TEXT NOT NULL, version INTEGER NOT NULL,
                PRIMARY KEY(entity, entity_id)
            );
            INSERT INTO metadata VALUES ('client_id', 'a');
            INSERT INTO metadata VALUES ('cursor', '7');
        """)
        db.execute(
            "INSERT INTO outbox (mutation_id, body) VALUES (?, ?)",
            (str(legacy.mutation_id), legacy.model_dump_json()),
        )
    db.close()

    with SQLiteStore(path, client_id="a") as store:
        assert store._get("outbox_schema") == "6"
        assert store.cursor == 7
        assert ids(store.pending(10)) == [legacy.mutation_id]
        row = store.db.execute("SELECT entity, entity_id, scope FROM outbox").fetchone()
        assert tuple(row) == ("task", "one", "task")
        store.enqueue(legacy)  # Same content and default options: a no-op.
    with SQLiteStore(path, client_id="a") as store:
        assert store.pending_count() == 1

    # 0.2.0 code can still open the upgraded file and insert a bare row.
    written_by_old_sdk = mutation("two")
    with sqlite3.connect(path) as db:
        db.execute(
            "INSERT INTO outbox (mutation_id, body) VALUES (?, ?)",
            (str(written_by_old_sdk.mutation_id), written_by_old_sdk.model_dump_json()),
        )
    db.close()
    with SQLiteStore(path, client_id="a", clock=lambda: 42.0) as store:
        row = store.db.execute(
            "SELECT entity, entity_id, scope, enqueued_at FROM outbox WHERE position=2"
        ).fetchone()
        assert tuple(row) == ("task", "two", "task", 42.0)
        assert ids(store.pending(10)) == [
            legacy.mutation_id,
            written_by_old_sdk.mutation_id,
        ]


async def test_newer_outbox_schema_is_refused(tmp_path):
    path = tmp_path / "local.db"
    with SQLiteStore(path, client_id="a") as store, store.db:
        store._set("outbox_schema", "99")
    with pytest.raises(ValueError, match="newer SDK"):
        SQLiteStore(path, client_id="a")


async def test_dependencies_wait_for_applied_prerequisites(tmp_path):
    with SQLiteStore(tmp_path / "local.db", client_id="a") as store:
        customer = mutation("customer")
        order = mutation("order")
        store.enqueue(customer)
        store.enqueue(order, depends_on=[customer.mutation_id])
        assert ids(store.pending(10)) == [customer.mutation_id]
        assert store.summary().blocked == 1
        assert not store.blocked()[0].needs_resolution

        store.acknowledge([result(customer)])
        assert ids(store.pending(10)) == [order.mutation_id]
        assert store.blocked() == []


async def test_registered_foreign_key_infers_dependency(client, tmp_path):
    with SQLiteStore(tmp_path / "local.db", client_id="a") as store:
        sdk = SyncClient(store, client)
        with pytest.raises(ValueError, match="<entity>.id"):
            sdk.register_entity(
                name="order", foreign_keys={"customer_id": "customer"}
            )
        sdk.register_entity(
            name="order", foreign_keys={"customer_id": "customer.id"}
        )
        customer = sdk.enqueue(
            entity="customer",
            entity_id="10",
            operation="create",
            payload={"name": "Ada"},
        )
        order = sdk.enqueue(
            entity="order",
            entity_id="50",
            operation="create",
            payload={"customer_id": 10},
            priority=100,
        )

        assert ids(store.pending(10)) == [customer.mutation_id]
        store.acknowledge([result(customer)])
        store.enqueue(order, priority=100)  # Replay keeps the inferred dependency.
        assert ids(store.pending(10)) == [order.mutation_id]


async def test_registered_foreign_key_does_not_assume_remote_record_is_missing(
    client, tmp_path
):
    with SQLiteStore(tmp_path / "local.db", client_id="a") as store:
        sdk = SyncClient(store, client)
        sdk.register_entity(
            name="order", foreign_keys={"customer_id": "customer.id"}
        )
        order = sdk.enqueue(
            entity="order",
            entity_id="50",
            operation="create",
            payload={"customer_id": 10},
        )

        assert ids(store.pending(10)) == [order.mutation_id]


async def test_inferred_dependency_survives_restart(tmp_path):
    path = tmp_path / "local.db"
    with SQLiteStore(path, client_id="a") as store:
        store.register_entity(
            name="order", foreign_keys={"customer_id": "customer.id"}
        )
        customer = mutation("10", entity="customer")
        order = mutation("50", entity="order", payload={"customer_id": 10})
        store.enqueue(customer)
        store.enqueue(order, priority=100)

    with SQLiteStore(path, client_id="a") as store:
        assert ids(store.pending(10)) == [customer.mutation_id]
        store.acknowledge([result(customer)])
        assert ids(store.pending(10)) == [order.mutation_id]


async def test_existing_store_looks_up_only_the_first_matching_parent(
    tmp_path, monkeypatch
):
    path = tmp_path / "local.db"
    parent = mutation("10", entity="customer")
    order = mutation("50", entity="order", payload={"customer_id": 10})
    with SQLiteStore(path, client_id="a") as store:
        store.register_entity(
            name="order", foreign_keys={"customer_id": "customer.entity_id"}
        )
        store.enqueue(mutation("other", entity="customer"))
        store.enqueue(mutation("10", entity="other"))
        store.enqueue(parent)
        store.quarantine(parent.mutation_id, reason="awaiting recovery")
        store.enqueue(mutation("10", entity="customer", operation="update"))
        store.db.execute("DROP INDEX outbox_unresolved_by_record")

    parsed = []
    validate = Mutation.model_validate_json

    def record_validation(cls, body):
        item = validate(body)
        parsed.append(item.mutation_id)
        return item

    monkeypatch.setattr(Mutation, "model_validate_json", classmethod(record_validation))
    with SQLiteStore(path, client_id="a") as store:
        assert store.db.execute(
            "SELECT 1 FROM sqlite_schema WHERE name='outbox_unresolved_by_record'"
        ).fetchone()
        await store.run_async("enqueue", order, priority=100)
        assert parsed == [parent.mutation_id]
        diagnostic = {item.mutation_id: item for item in store.diagnostics()}[
            order.mutation_id
        ]
        assert diagnostic.inferred_dependencies == frozenset({parent.mutation_id})
        assert order.mutation_id not in ids(store.pending(10))


async def test_schema_registry_survives_restart_and_requires_versioned_migration(
    tmp_path,
):
    path = tmp_path / "local.db"
    with SQLiteStore(path, client_id="a") as store:
        store.register_entity(
            name="order", foreign_keys={"customer_id": "customer.id"}
        )

    with SQLiteStore(path, client_id="a") as store:
        customer = mutation("10", entity="customer")
        order = mutation("50", entity="order", payload={"customer_id": "10"})
        store.enqueue(customer)
        store.enqueue(order, priority=100)
        assert ids(store.pending(10)) == [customer.mutation_id]
        with pytest.raises(ValueError, match="higher version"):
            store.register_entity(name="order", foreign_keys={})
        store.register_entity(name="order", foreign_keys={}, version=2)

    with SQLiteStore(path, client_id="a") as store:
        assert store._schema_versions["order"] == 2
        assert store._foreign_keys["order"] == ()


async def test_composite_foreign_key_is_tenant_safe_and_handles_updates(tmp_path):
    with SQLiteStore(tmp_path / "local.db", client_id="a") as store:
        store.register_entity(
            name="order",
            foreign_keys=[
                ForeignKey(
                    fields=("tenant_id", "customer_id"),
                    entity="customer",
                    target_fields=("tenant_id", "customer_id"),
                )
            ],
        )
        wrong_tenant = mutation(
            "customer-6",
            entity="customer",
            payload={"tenant_id": 6, "customer_id": 10},
        )
        matching = mutation(
            "customer-5",
            entity="customer",
            payload={"tenant_id": 5, "customer_id": 10},
        )
        order_update = mutation(
            "order-50",
            entity="order",
            operation="update",
            payload={"tenant_id": 5, "customer_id": 10},
        )
        store.enqueue(wrong_tenant)
        store.enqueue(matching)
        store.enqueue(order_update, priority=100)

        diagnostic = {item.mutation_id: item for item in store.diagnostics()}[
            order_update.mutation_id
        ]
        assert diagnostic.inferred_dependencies == frozenset(
            {matching.mutation_id}
        )
        assert wrong_tenant.mutation_id not in diagnostic.inferred_dependencies
        assert ids(store.pending(10)) == [matching.mutation_id, wrong_tenant.mutation_id]


@pytest.mark.parametrize("operation", ["delete", "update"])
async def test_parent_delete_waits_for_local_child_cleanup(tmp_path, operation):
    with SQLiteStore(tmp_path / "local.db", client_id="a") as store:
        store.register_entity(
            name="order", foreign_keys={"customer_id": "customer.id"}
        )
        with store.db:
            store.db.execute(
                "INSERT INTO records VALUES (?, ?, ?, ?)",
                ("order", "50", '{"customer_id":"10"}', 1),
            )
        child_cleanup = mutation(
            "50",
            entity="order",
            operation=operation,
            payload={"customer_id": None} if operation == "update" else {},
        )
        parent_delete = mutation("10", entity="customer", operation="delete")
        store.enqueue(child_cleanup)
        store.enqueue(parent_delete, priority=100)

        assert ids(store.pending(10)) == [child_cleanup.mutation_id]
        diagnostic = {item.mutation_id: item for item in store.diagnostics()}[
            parent_delete.mutation_id
        ]
        assert diagnostic.inferred_dependencies == frozenset(
            {child_cleanup.mutation_id}
        )
        store.acknowledge([result(child_cleanup)])
        assert ids(store.pending(10)) == [parent_delete.mutation_id]


async def test_explicit_dependency_wins_when_inference_finds_the_same_edge(tmp_path):
    with SQLiteStore(tmp_path / "local.db", client_id="a") as store:
        store.register_entity(
            name="order", foreign_keys={"customer_id": "customer.id"}
        )
        customer = mutation("10", entity="customer")
        order = mutation("50", entity="order", payload={"customer_id": "10"})
        store.enqueue(customer)
        store.enqueue(order, depends_on=[customer.mutation_id])

        diagnostic = {item.mutation_id: item for item in store.diagnostics()}[
            order.mutation_id
        ]
        assert diagnostic.explicit_dependencies == frozenset(
            {customer.mutation_id}
        )
        assert diagnostic.inferred_dependencies == frozenset()


async def test_reference_to_pending_parent_delete_is_rejected_atomically(tmp_path):
    with SQLiteStore(tmp_path / "local.db", client_id="a") as store:
        store.register_entity(
            name="order", foreign_keys={"customer_id": "customer.id"}
        )
        parent_delete = mutation("10", entity="customer", operation="delete")
        store.enqueue(parent_delete)
        with pytest.raises(ValueError, match="pending deletion"):
            store.enqueue(
                mutation("50", entity="order", payload={"customer_id": "10"})
            )
        assert store.pending_count() == 1


async def test_indirect_dependency_cycle_is_rejected(tmp_path):
    with SQLiteStore(tmp_path / "local.db", client_id="a") as store:
        first, second = mutation("first"), mutation("second")
        store.enqueue(first)
        store.enqueue(second, depends_on=[first.mutation_id])

        with pytest.raises(ValueError, match="scheduling options"):
            store.enqueue(first, depends_on=[second.mutation_id])


async def test_concurrent_enqueue_and_scheduling_stress(tmp_path):
    path = tmp_path / "local.db"
    with SQLiteStore(path, client_id="a"):
        pass

    async def produce(store: SQLiteStore, producer: int):
        dependencies = {}
        for item in range(50):
            entity_id = f"{producer}-{item}"
            customer = mutation(entity_id, entity="customer")
            order = mutation(
                entity_id,
                entity="order",
                payload={"customer_id": entity_id},
            )
            await store.run_async("enqueue", customer)
            await store.run_async("enqueue", order, priority=100)
            dependencies[order.mutation_id] = customer.mutation_id
        return dependencies

    applied = []
    with SQLiteStore(path, client_id="a") as scheduler:
        scheduler.register_entity(
            name="order", foreign_keys={"customer_id": "customer.id"}
        )
        producers = [
            asyncio.create_task(produce(scheduler, producer)) for producer in range(4)
        ]
        while not all(producer.done() for producer in producers) or scheduler.pending_count():
            batch = scheduler.pending(25)
            if not batch:
                await asyncio.sleep(0)
                continue
            scheduler.acknowledge([result(item) for item in batch])
            applied.extend(item.mutation_id for item in batch)

    dependencies = {}
    for produced in await asyncio.gather(*producers):
        dependencies.update(produced)
    positions = {mutation_id: position for position, mutation_id in enumerate(applied)}
    assert len(applied) == 400
    assert len(positions) == 400
    assert all(positions[parent] < positions[child] for child, parent in dependencies.items())


@pytest.mark.parametrize("status", ["conflict", "rejected"])
async def test_failed_prerequisite_blocks_until_resolved(tmp_path, status):
    with SQLiteStore(tmp_path / "local.db", client_id="a") as store:
        customer, order, later = (
            mutation("customer"),
            mutation("order"),
            mutation("order", operation="update"),
        )
        store.enqueue(customer)
        store.enqueue(order, depends_on=[customer.mutation_id])
        store.enqueue(later)
        store.acknowledge([result(customer, status)])

        assert store.pending(10) == []
        [blocked] = store.blocked()
        assert blocked.mutation_id == order.mutation_id
        assert blocked.prerequisites == {customer.mutation_id: status}
        assert blocked.needs_resolution
        assert blocked.state == "dependency_failed"
        assert blocked.dependency_failures == {customer.mutation_id: None}
        summary = store.summary()
        assert (summary.blocked, summary.queued_behind, summary.pending) == (1, 1, 2)
        assert summary.dependency_failed == 2

        with pytest.raises(ValueError, match="will never be applied"):
            store.enqueue(mutation("x"), depends_on=[customer.mutation_id])
        store.cancel(order.mutation_id)
        assert ids(store.pending(10)) == [later.mutation_id]


async def test_enqueue_validates_dependencies_and_options(tmp_path):
    with SQLiteStore(tmp_path / "local.db", client_id="a") as store:
        first = mutation()
        with pytest.raises(ValueError, match="Unknown prerequisite"):
            store.enqueue(first, depends_on=[uuid4()])
        with pytest.raises(ValueError, match="itself"):
            store.enqueue(first, depends_on=[first.mutation_id])
        with pytest.raises(TypeError, match="priority"):
            store.enqueue(first, priority=True)
        with pytest.raises(ValueError, match="finite"):
            store.enqueue(first, not_before=float("nan"))
        with pytest.raises(ValueError, match="scope"):
            store.enqueue(first, scope="")
        assert store.pending_count() == 0

        store.enqueue(first, priority=2, scope="tenant")
        store.enqueue(first, priority=2, scope="tenant")
        with pytest.raises(ValueError, match="scheduling options"):
            store.enqueue(first, priority=3, scope="tenant")
        assert store.pending_count() == 1


async def test_admission_limit_is_visible_and_replay_safe(tmp_path):
    with SQLiteStore(tmp_path / "local.db", client_id="a", max_pending=2) as store:
        first, second = mutation("1"), mutation("2")
        store.enqueue(first)
        store.enqueue(second)
        with pytest.raises(QueueFull):
            store.enqueue(mutation("3"))
        store.enqueue(second)  # Already accepted: not an admission.
        store.quarantine(first.mutation_id, reason="held")
        with pytest.raises(QueueFull):
            store.enqueue(mutation("3"))
        store.acknowledge([result(second)])
        store.enqueue(mutation("3"))
    with pytest.raises(ValueError, match="max_pending"):
        SQLiteStore(tmp_path / "other.db", client_id="a", max_pending=0)


async def test_not_before_and_defer_use_the_store_clock(tmp_path):
    now = [100.0]
    with SQLiteStore(
        tmp_path / "local.db", client_id="a", clock=lambda: now[0]
    ) as store:
        delayed, other = mutation("delayed"), mutation("other")
        store.enqueue(delayed, not_before=150)
        store.enqueue(other)
        assert ids(store.pending(10)) == [other.mutation_id]
        assert store.summary().deferred == 1

        assert store.defer([other.mutation_id], until=120, error="E_LIMIT") == 1
        assert store.pending(10) == []
        row = store.db.execute(
            "SELECT attempts, last_error FROM outbox WHERE mutation_id=?",
            (str(other.mutation_id),),
        ).fetchone()
        assert tuple(row) == (1, "E_LIMIT")
        now[0] = 150
        assert ids(store.pending(10)) == [delayed.mutation_id, other.mutation_id]
        with pytest.raises(ValueError, match="finite"):
            store.defer([other.mutation_id], until=float("inf"))


async def test_quarantine_release_and_cancel_rules(tmp_path):
    with SQLiteStore(tmp_path / "local.db", client_id="a") as store:
        held, sent = mutation("held"), mutation("sent")
        store.enqueue(held)
        store.enqueue(sent)
        store.quarantine(held.mutation_id, reason="operator review")
        assert ids(store.pending(10)) == [sent.mutation_id]
        assert store.summary().quarantined == 1
        with pytest.raises(ValueError, match="quarantined, not pending"):
            store.quarantine(held.mutation_id, reason="again")
        with pytest.raises(ValueError, match="reason"):
            store.quarantine(sent.mutation_id, reason="")
        store.release(held.mutation_id)
        assert ids(store.pending(10)) == [held.mutation_id, sent.mutation_id]

        store.mark_dispatched([sent.mutation_id])
        assert store.summary().dispatched_unacknowledged == 1
        with pytest.raises(ValueError, match="may have committed"):
            store.cancel(sent.mutation_id)
        # A late result settles a quarantined mutation that had committed.
        store.quarantine(sent.mutation_id, reason="investigating")
        store.acknowledge([result(sent)])
        assert store.results()[0].mutation_id == sent.mutation_id
        with pytest.raises(ValueError, match="applied and cannot be cancelled"):
            store.cancel(sent.mutation_id)
        with pytest.raises(ValueError, match="Unknown mutation"):
            store.release(uuid4())

        store.cancel(held.mutation_id)
        assert store.pending_count() == 0
        assert len(store.results()) == 1


async def test_client_sends_dependents_after_prerequisites_commit(client, tmp_path):
    with SQLiteStore(tmp_path / "local.db", client_id="a") as store:
        sdk = SyncClient(store, client)
        parent = sdk.enqueue(entity="task", entity_id="parent", operation="create")
        child = sdk.enqueue(
            entity="task",
            entity_id="child",
            operation="create",
            depends_on=[parent.mutation_id],
        )
        report = await sdk.sync_once()
        # Two batches: the child became eligible only after the parent applied.
        assert report.pushed == 2
        assert ids(store.results()) == [parent.mutation_id, child.mutation_id]
        assert all(item.status == "applied" for item in store.results())


async def test_client_conflict_blocks_dependents(client, tmp_path):
    with SQLiteStore(tmp_path / "local.db", client_id="a") as store:
        sdk = SyncClient(store, client)
        parent = sdk.enqueue(
            entity="task", entity_id="p", operation="update", base_version=9
        )
        sdk.enqueue(
            entity="task",
            entity_id="c",
            operation="create",
            depends_on=[parent.mutation_id],
        )
        report = await sdk.sync_once()
        assert report.pushed == 1
        assert store.results()[0].status == "conflict"
        assert store.blocked()[0].needs_resolution


async def test_client_priority_and_dispatch_tracking(client, tmp_path):
    offline = [True]

    async def handle(request):
        if offline[0] and request.method == "POST":
            raise httpx.ConnectError("offline", request=request)
        return await client.request(
            request.method,
            str(request.url),
            content=request.content,
            headers=request.headers,
        )

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(handle), base_url="http://test"
    ) as http:
        with SQLiteStore(
            tmp_path / "local.db",
            client_id="a",
            policy=SchedulingPolicy(max_per_scope=10),
        ) as store:
            sdk = SyncClient(store, http, batch_size=1, clock=lambda: 0)
            low = sdk.enqueue(entity="task", entity_id="low", operation="create")
            high = sdk.enqueue(
                entity="task", entity_id="high", operation="create", priority=5
            )
            assert (await sdk.sync_once()).retry_at is not None
            # The failed attempt was recorded before network I/O.
            with pytest.raises(ValueError, match="may have committed"):
                store.cancel(high.mutation_id)
            store.cancel(low.mutation_id)

            offline[0] = False
            store.schedule_retry(0, 0)
            await sdk.sync_once()
            assert ids(store.results()) == [high.mutation_id]


async def test_quarantined_mutation_holds_its_record(tmp_path):
    with SQLiteStore(tmp_path / "local.db", client_id="a") as store:
        create, update, other = (
            mutation("one"),
            mutation("one", operation="update"),
            mutation("two"),
        )
        for item in (create, update, other):
            store.enqueue(item)
        store.quarantine(create.mutation_id, reason="review")
        # The update must not overtake the held create for the same record.
        assert ids(store.pending(10)) == [other.mutation_id]
        summary = store.summary()
        assert (summary.quarantined, summary.queued_behind, summary.stalled) == (
            1,
            1,
            1,
        )
        store.release(create.mutation_id)
        assert ids(store.pending(10)) == [
            create.mutation_id,
            update.mutation_id,
            other.mutation_id,
        ]


async def test_needs_resolution_is_transitive(tmp_path):
    with SQLiteStore(tmp_path / "local.db", client_id="a") as store:
        root, stuck, behind = mutation("root"), mutation("x"), mutation("x")
        child, waiting = mutation("child"), mutation("waiting")
        store.enqueue(root)
        store.enqueue(stuck, depends_on=[root.mutation_id])
        store.enqueue(behind)  # Same record as `stuck`: queued behind it.
        store.enqueue(child, depends_on=[behind.mutation_id])
        store.enqueue(waiting, depends_on=[root.mutation_id])
        store.acknowledge([result(root, "conflict")])

        blocked = {item.mutation_id: item for item in store.blocked()}
        assert blocked[stuck.mutation_id].needs_resolution
        # Its prerequisite is still pending, but can never be sent on its own.
        assert blocked[child.mutation_id].prerequisites == {
            behind.mutation_id: "pending"
        }
        assert blocked[child.mutation_id].needs_resolution
        assert blocked[child.mutation_id].state == "dependency_failed"
        assert blocked[child.mutation_id].dependency_failures == {
            root.mutation_id: None
        }
        assert store.summary().stalled == 4

    with SQLiteStore(tmp_path / "healthy.db", client_id="a") as store:
        first, second = mutation("p"), mutation("c")
        store.enqueue(first, not_before=1e12)  # Deferred, not stalled.
        store.enqueue(second, depends_on=[first.mutation_id])
        assert not store.blocked()[0].needs_resolution
        assert store.summary().stalled == 0


def _create_v5_database(path):
    """Create a schema-v5 SQLite database with mixed outbox statuses and dependencies."""
    applied_m = mutation("applied-rec")
    conflict_m = mutation("conflict-rec")
    rejected_m = mutation("rejected-rec")
    cancelled_m = mutation("cancelled-rec")
    quarantined_m = mutation("quarantined-rec")
    pending_m = mutation("pending-rec")
    dependent_m = mutation("dependent-rec")

    applied_r = MutationResult(
        mutation_id=applied_m.mutation_id, status="applied", server_version=3
    )
    conflict_r = MutationResult(
        mutation_id=conflict_m.mutation_id,
        status="conflict",
        message="version conflict",
    )
    rejected_r = MutationResult(
        mutation_id=rejected_m.mutation_id, status="rejected", message="invalid payload"
    )

    with sqlite3.connect(path) as db:
        db.executescript("""
            CREATE TABLE metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE outbox (
                position INTEGER PRIMARY KEY AUTOINCREMENT,
                mutation_id TEXT UNIQUE NOT NULL,
                body TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                result TEXT,
                entity TEXT,
                entity_id TEXT,
                scope TEXT,
                priority INTEGER NOT NULL DEFAULT 0,
                not_before REAL NOT NULL DEFAULT 0,
                enqueued_at REAL NOT NULL DEFAULT 0,
                attempts INTEGER NOT NULL DEFAULT 0,
                dispatch_count INTEGER NOT NULL DEFAULT 0,
                last_dispatched_at REAL,
                last_error TEXT,
                recovery_held INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE records (
                entity TEXT NOT NULL,
                entity_id TEXT NOT NULL,
                payload TEXT NOT NULL,
                version INTEGER NOT NULL,
                PRIMARY KEY(entity, entity_id)
            );
            CREATE TABLE outbox_dependencies (
                mutation_id TEXT NOT NULL,
                depends_on TEXT NOT NULL,
                kind TEXT NOT NULL DEFAULT 'explicit',
                PRIMARY KEY (mutation_id, depends_on)
            );
            CREATE TABLE entity_schemas (
                name TEXT PRIMARY KEY,
                version INTEGER NOT NULL,
                foreign_keys TEXT NOT NULL
            );
            CREATE TABLE snapshot_records (
                entity TEXT NOT NULL,
                entity_id TEXT NOT NULL,
                payload TEXT NOT NULL,
                version INTEGER NOT NULL,
                PRIMARY KEY(entity, entity_id)
            );
            INSERT INTO metadata VALUES ('client_id', 'a');
            INSERT INTO metadata VALUES ('cursor', '42');
            INSERT INTO metadata VALUES ('outbox_schema', '5');
        """)
        rows = [
            (applied_m, "applied", applied_r.model_dump_json(), 1, 0),
            (conflict_m, "conflict", conflict_r.model_dump_json(), 1, 0),
            (rejected_m, "rejected", rejected_r.model_dump_json(), 1, 0),
            (cancelled_m, "cancelled", None, 0, 0),
            (quarantined_m, "quarantined", None, 1, 1),
            (pending_m, "pending", None, 0, 0),
            (dependent_m, "pending", None, 0, 0),
        ]
        for item, status, res_json, dispatch_count, recovery_held in rows:
            db.execute(
                "INSERT INTO outbox (mutation_id, body, status, result, entity, "
                "entity_id, scope, enqueued_at, dispatch_count, recovery_held) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    str(item.mutation_id),
                    item.model_dump_json(),
                    status,
                    res_json,
                    item.entity,
                    item.entity_id,
                    item.entity,
                    10.0,
                    dispatch_count,
                    recovery_held,
                ),
            )
        db.execute(
            "INSERT INTO outbox_dependencies (mutation_id, depends_on, kind) "
            "VALUES (?, ?, 'explicit')",
            (str(dependent_m.mutation_id), str(pending_m.mutation_id)),
        )
    db.close()
    return {
        "applied": (applied_m, applied_r),
        "conflict": (conflict_m, conflict_r),
        "rejected": (rejected_m, rejected_r),
        "cancelled": cancelled_m,
        "quarantined": quarantined_m,
        "pending": pending_m,
        "dependent": dependent_m,
    }


async def test_v5_outbox_migrates_to_v6_and_preserves_state(tmp_path):
    path = tmp_path / "v5.db"
    items = _create_v5_database(path)

    with SQLiteStore(path, client_id="a") as store:
        assert store._get("outbox_schema") == "6"
        assert store.cursor == 42

        columns = {
            row["name"]: row for row in store.db.execute("PRAGMA table_info(outbox)")
        }
        assert columns["body"]["notnull"] == 1
        assert columns["compacted_body_sha256"]["notnull"] == 0
        assert columns["compacted_operation"]["notnull"] == 0

        stored = {
            row["mutation_id"]: row
            for row in store.db.execute(
                "SELECT mutation_id, body, status, result, compacted_body_sha256, "
                "compacted_operation FROM outbox"
            )
        }
        assert len(stored) == 7
        for row in stored.values():
            assert row["body"]
            assert row["compacted_body_sha256"] is None
            assert row["compacted_operation"] is None

        applied_m, applied_r = items["applied"]
        conflict_m, conflict_r = items["conflict"]
        rejected_m, rejected_r = items["rejected"]
        assert stored[str(applied_m.mutation_id)]["body"] == applied_m.model_dump_json()
        assert (
            stored[str(conflict_m.mutation_id)]["body"] == conflict_m.model_dump_json()
        )
        assert (
            stored[str(rejected_m.mutation_id)]["body"] == rejected_m.model_dump_json()
        )
        assert store.results() == [applied_r, conflict_r, rejected_r]
        assert ids(store.pending(10)) == [items["pending"].mutation_id]
        assert [b.mutation_id for b in store.blocked()] == [
            items["dependent"].mutation_id
        ]
        assert (
            store.db.execute("SELECT COUNT(*) FROM outbox_dependencies").fetchone()[0]
            == 1
        )


async def test_v5_migration_fault_leaves_v5_usable(tmp_path, monkeypatch):
    path = tmp_path / "v5_fault.db"
    items = _create_v5_database(path)

    original_set = SQLiteStore._set

    def fail_on_schema_bump(self, key: str, value: str) -> None:
        if key == "outbox_schema":
            raise RuntimeError("injected migration failure")
        original_set(self, key, value)

    monkeypatch.setattr(SQLiteStore, "_set", fail_on_schema_bump)
    with pytest.raises(RuntimeError, match="injected migration failure"):
        SQLiteStore(path, client_id="a")

    with sqlite3.connect(path) as db:
        db.row_factory = sqlite3.Row
        version = db.execute(
            "SELECT value FROM metadata WHERE key='outbox_schema'"
        ).fetchone()[0]
        cursor = db.execute("SELECT value FROM metadata WHERE key='cursor'").fetchone()[
            0
        ]
        columns = {row[1] for row in db.execute("PRAGMA table_info(outbox)")}
        assert version == "5"
        assert cursor == "42"
        assert "compacted_body_sha256" not in columns
        assert "compacted_operation" not in columns
        count = db.execute("SELECT COUNT(*) FROM outbox").fetchone()[0]
        assert count == 7
    db.close()

    monkeypatch.undo()
    with SQLiteStore(path, client_id="a") as store:
        assert store._get("outbox_schema") == "6"
        assert store.cursor == 42
        assert ids(store.pending(10)) == [items["pending"].mutation_id]


@pytest.mark.parametrize(
    ("body_override", "sha_override", "op_override"),
    [
        ("compacted", "valid", "valid"),
        ("", None, None),
        ("nonempty", "valid", None),
        ("nonempty", None, "create"),
        ("nonempty", "valid", "create"),
        ("", "valid", None),
        ("", None, "create"),
        ("", b"short", "create"),
        ("", "valid", "upsert"),
    ],
)
async def test_unresolved_readers_reject_compacted_or_inconsistent_rows(
    tmp_path, body_override, sha_override, op_override
):
    def corrupt_row(store: SQLiteStore, item: Mutation) -> None:
        raw_body = item.model_dump_json()
        digest = hashlib.sha256(raw_body.encode("utf-8")).digest()
        new_body = "" if body_override in ("compacted", "") else raw_body
        new_sha = digest if sha_override == "valid" else sha_override
        new_op = item.operation if op_override == "valid" else op_override
        with store.db:
            store.db.execute(
                "UPDATE outbox SET body=?, compacted_body_sha256=?, "
                "compacted_operation=? WHERE mutation_id=?",
                (new_body, new_sha, new_op, str(item.mutation_id)),
            )

    # 1. Selected rows are validated by both read and claim paths.
    with SQLiteStore(tmp_path / "dispatch.db", client_id="a") as store:
        item = mutation("one")
        store.enqueue(item)
        corrupt_row(store, item)
        with pytest.raises(OutboxIntegrityError):
            store.pending(10)
        with pytest.raises(OutboxIntegrityError):
            store._prepare_dispatch(10)

    # 2. Forward inference through both ID and alternate-key relationships.
    with SQLiteStore(tmp_path / "forward_id.db", client_id="a") as store:
        store.register_entity(
            name="order", foreign_keys=(ForeignKey(("customer_id",), "customer"),)
        )
        cust = mutation("c1", entity="customer", payload={"id": "c1"})
        store.enqueue(cust)
        corrupt_row(store, cust)
        order = mutation(
            "o1", entity="order", payload={"id": "o1", "customer_id": "c1"}
        )
        with pytest.raises(OutboxIntegrityError):
            store.enqueue(order)

    with SQLiteStore(tmp_path / "forward_key.db", client_id="a") as store:
        store.register_entity(
            name="order",
            foreign_keys=(
                ForeignKey(("customer_code",), "customer", target_fields=("code",)),
            ),
        )
        cust = mutation("c1", entity="customer", payload={"id": "c1", "code": "C1"})
        store.enqueue(cust)
        corrupt_row(store, cust)
        order = mutation(
            "o1", entity="order", payload={"id": "o1", "customer_code": "C1"}
        )
        with pytest.raises(OutboxIntegrityError):
            store.enqueue(order)

    # 3. Reverse inference for a parent delete.
    with SQLiteStore(tmp_path / "reverse.db", client_id="a") as store:
        store.register_entity(
            name="order", foreign_keys=(ForeignKey(("customer_id",), "customer"),)
        )
        order = mutation(
            "o1", entity="order", payload={"id": "o1", "customer_id": "c1"}
        )
        store.enqueue(order)
        corrupt_row(store, order)
        delete_cust = mutation(
            "c1", entity="customer", operation="delete", payload={"id": "c1"}
        )
        with pytest.raises(OutboxIntegrityError):
            store.enqueue(delete_cust)

    # 4. uncertain_mutations() and reconcile_mutation()
    with SQLiteStore(tmp_path / "reconcile.db", client_id="a") as store:
        item = mutation("u1")
        store.enqueue(item)
        store._prepare_dispatch(10)
        store.quarantine(item.mutation_id, reason="lost reply")
        corrupt_row(store, item)
        with pytest.raises(OutboxIntegrityError):
            store.uncertain_mutations(10)
        with pytest.raises(OutboxIntegrityError):
            store.reconcile_mutation(
                item, MutationHistory(state="history_unavailable", epoch=store.epoch)
            )


async def test_duplicate_enqueue_compares_compacted_sha256_and_options(tmp_path):
    from datetime import timedelta

    with SQLiteStore(tmp_path / "local.db", client_id="a", max_pending=1) as store:
        prereq = mutation("prereq")
        store.enqueue(prereq)
        store.acknowledge([result(prereq)])

        created = datetime(2026, 1, 1, tzinfo=UTC)
        item = Mutation(
            mutation_id=uuid4(),
            client_id="a",
            entity="task",
            entity_id="one",
            operation="create",
            payload={"b": 2, "a": 1},
            created_at=created,
        )
        store.enqueue(
            item,
            depends_on=[prereq.mutation_id],
            priority=2,
            scope="custom",
            not_before=10.0,
        )
        store.acknowledge(
            [
                MutationResult(
                    mutation_id=item.mutation_id, status="applied", server_version=1
                )
            ]
        )
        assert store.compact_acknowledged().rows_compacted == 1
        digest = hashlib.sha256(item.model_dump_json().encode("utf-8")).digest()
        assert not store.reconcile_mutation(
            item, MutationHistory(state="history_unavailable", epoch=store.epoch)
        )

        # Fill outbox to max_pending=1 before re-enqueuing the compacted duplicate.
        filler = mutation("filler")
        store.enqueue(filler)
        with pytest.raises(QueueFull):
            store.enqueue(mutation("overflow"))

        # Exact match (digest + options + explicit edges) is a no-op even at limit.
        store.enqueue(
            item.model_copy(deep=True),
            depends_on=[prereq.mutation_id],
            priority=2,
            scope="custom",
            not_before=10.0,
        )
        row = store.db.execute(
            "SELECT body, status, compacted_body_sha256, compacted_operation "
            "FROM outbox WHERE mutation_id=?",
            (str(item.mutation_id),),
        ).fetchone()
        assert row["body"] == ""
        assert row["status"] == "applied"
        assert row["compacted_body_sha256"] == digest
        assert row["compacted_operation"] == "create"
        assert ids(store.pending(10)) == [filler.mutation_id]

        # Changed timestamp (same wire fingerprint, different model_dump_json) fails.
        changed_ts = item.model_copy(
            update={"created_at": created + timedelta(seconds=1)}
        )
        with pytest.raises(ValueError, match="different content"):
            store.enqueue(
                changed_ts,
                depends_on=[prereq.mutation_id],
                priority=2,
                scope="custom",
                not_before=10.0,
            )

        # Changed payload value fails.
        changed_payload = item.model_copy(update={"payload": {"b": 3, "a": 1}})
        with pytest.raises(ValueError, match="different content"):
            store.enqueue(
                changed_payload,
                depends_on=[prereq.mutation_id],
                priority=2,
                scope="custom",
                not_before=10.0,
            )

        # Changed JSON key ordering (different model_dump_json UTF-8 bytes) fails.
        reordered_payload = item.model_copy(update={"payload": {"a": 1, "b": 2}})
        with pytest.raises(ValueError, match="different content"):
            store.enqueue(
                reordered_payload,
                depends_on=[prereq.mutation_id],
                priority=2,
                scope="custom",
                not_before=10.0,
            )

        # Changed priority, scope, delay, or explicit edge fails.
        with pytest.raises(ValueError, match="scheduling options"):
            store.enqueue(
                item,
                depends_on=[prereq.mutation_id],
                priority=3,
                scope="custom",
                not_before=10.0,
            )
        with pytest.raises(ValueError, match="scheduling options"):
            store.enqueue(
                item,
                depends_on=[prereq.mutation_id],
                priority=2,
                scope="other",
                not_before=10.0,
            )
        with pytest.raises(ValueError, match="scheduling options"):
            store.enqueue(
                item,
                depends_on=[prereq.mutation_id],
                priority=2,
                scope="custom",
                not_before=11.0,
            )
        with pytest.raises(ValueError, match="scheduling options"):
            store.enqueue(
                item,
                depends_on=[],
                priority=2,
                scope="custom",
                not_before=10.0,
            )

        # Inconsistent compacted_operation with matching sha256 fails as integrity error.
        with store.db:
            store.db.execute(
                "UPDATE outbox SET compacted_operation='delete' WHERE mutation_id=?",
                (str(item.mutation_id),),
            )
        with pytest.raises(OutboxIntegrityError):
            store.enqueue(
                item,
                depends_on=[prereq.mutation_id],
                priority=2,
                scope="custom",
                not_before=10.0,
            )

        # Partial summary fails as integrity error.
        with store.db:
            store.db.execute(
                "UPDATE outbox SET compacted_operation=NULL WHERE mutation_id=?",
                (str(item.mutation_id),),
            )
        with pytest.raises(OutboxIntegrityError):
            store.enqueue(
                item,
                depends_on=[prereq.mutation_id],
                priority=2,
                scope="custom",
                not_before=10.0,
            )


async def test_dispatch_materializes_only_selected_payloads(tmp_path):
    with SQLiteStore(tmp_path / "payloads.db", client_id="a", clock=lambda: 0) as store:
        blocked = mutation("blocked")
        store.enqueue(blocked, not_before=10)
        for i in range(10):
            store.enqueue(mutation(f"dependent-{i}"), depends_on=[blocked.mutation_id])
        independent = mutation("independent")
        store.enqueue(independent)
        # Malformed JSON must fail when it is selected, even after restart.
        with store.db:
            store.db.execute(
                "UPDATE outbox SET body='{' WHERE mutation_id=?",
                (str(blocked.mutation_id),),
            )
        payload_rows = []

        def observe(cursor, values):
            row = sqlite3.Row(cursor, values)
            columns = row.keys()
            if "body" in columns:
                payload_rows.append(row["mutation_id"])
            return row

        store.db.row_factory = observe
        assert store._prepare_dispatch(1)[0] == [independent]
        assert payload_rows == [str(independent.mutation_id)]
        store.acknowledge([result(independent)])
    with SQLiteStore(
        tmp_path / "payloads.db", client_id="a", clock=lambda: 10
    ) as store:
        with pytest.raises(OutboxIntegrityError, match="invalid body"):
            store._prepare_dispatch(1)
        assert (
            store.db.execute(
                "SELECT dispatch_count FROM outbox WHERE mutation_id=?",
                (str(blocked.mutation_id),),
            ).fetchone()[0]
            == 0
        )


async def test_dependency_diagnostics_walk_deep_queue_in_order(tmp_path):
    with SQLiteStore(tmp_path / "deep.db", client_id="a") as store:
        root = previous = mutation("terminal")
        store.enqueue(root)
        for i in range(1_100):
            item = mutation(f"chain-{i}")
            store.enqueue(item, depends_on=[previous.mutation_id])
            previous = item
        store.acknowledge([result(root, status="rejected")])
        assert store.summary().dependency_failed == 1_100
        assert store.diagnostics()[-1].dependency_failures == {root.mutation_id: None}
        assert not store.pending(100)


async def test_summary_counts_shared_terminal_failures_without_expanding_them(tmp_path):
    with SQLiteStore(tmp_path / "shared.db", client_id="a") as store:
        roots = [mutation(f"root-{i}") for i in range(16)]
        for root in roots:
            store.enqueue(root)
        first = mutation("shared")
        store.enqueue(first, depends_on=[root.mutation_id for root in roots])
        for _ in range(16):
            store.enqueue(mutation("shared"))
        store.acknowledge([result(root, status="rejected") for root in roots])

        assert store.summary().dependency_failed == 17
        pending, _ = store._load_pending()
        assert all(
            len(causes) == 1
            for causes in store._failure_roots(pending, first_only=True).values()
        )
        assert set(store.diagnostics()[-1].dependency_failures) == {
            root.mutation_id for root in roots
        }


async def test_diagnostic_budgets_report_partial_pages_without_changing_eligibility(
    tmp_path, monkeypatch
):
    import json

    with SQLiteStore(tmp_path / "bounded.db", client_id="a") as store:
        roots = [mutation(f"root-{i}") for i in range(24)]
        for item in roots:
            store.enqueue(item)
        dependent = mutation("dependent")
        store.enqueue(dependent, depends_on=[item.mutation_id for item in roots])
        store.acknowledge([result(item, status="conflict") for item in roots])
        free = mutation("independent")
        store.enqueue(free)

        details = store.diagnostics()
        assert details.truncation_reasons == ("cause_limit",)
        assert len(details[-2].dependency_failures) == 16
        assert details[-2].needs_resolution
        assert not store.blocked().complete
        assert store.summary().dependency_failed == 1
        assert store.pending(10) == [free]

        first = store.diagnostics(limit=5)
        assert first.truncation_reasons == ("record_limit",)
        second = store.diagnostics(limit=5, after_position=first.next_position)
        assert not set(ids(first)) & set(ids(second))
        assert second.truncation_reasons == ("paged", "record_limit")

        monkeypatch.setattr("sync_sdk.store._MAX_DIAGNOSTIC_EDGES", 3)
        edge_page = store.diagnostics()
        assert edge_page.truncation_reasons == ("edge_limit",)
        assert edge_page[-1].scheduling_state == "unavailable"
        assert sum(len(row.explicit_dependencies) for row in edge_page) <= 3

        monkeypatch.setattr("sync_sdk.store._MAX_DIAGNOSTIC_BYTES", 2048)
        byte_page = store.diagnostics()
        assert "byte_limit" in byte_page.truncation_reasons
        assert byte_page.next_position is not None
        assert len(json.dumps(byte_page.to_dict()).encode()) <= 2048
        assert store.pending(10) == [free]


async def test_selected_only_loading_rejects_unresolved_compaction_metadata(tmp_path):
    with SQLiteStore(tmp_path / "outbox.db", client_id="a") as store:
        first, deferred = mutation("first"), mutation("deferred")
        store.enqueue(first)
        store.enqueue(deferred, not_before=1e12)
        with store.db:
            store.db.execute(
                "UPDATE outbox SET compacted_operation='create' WHERE mutation_id=?",
                (str(deferred.mutation_id),),
            )
        with pytest.raises(OutboxIntegrityError, match="invalid body metadata"):
            store._prepare_dispatch(1)
        assert store.diagnostics()[0].dispatch_count == 0


@pytest.mark.parametrize("seed", [1, 17, 27])
async def test_metadata_claim_matches_scheduler_on_seeded_queues(tmp_path, seed):
    rng = random.Random(seed)
    policy = SchedulingPolicy(aging_interval=10, max_per_scope=3)
    clock = [0.0]
    with SQLiteStore(
        tmp_path / "parity.db", client_id="a", policy=policy, clock=lambda: clock[0]
    ) as store:
        expected = []
        applied = set()
        for i in range(80):
            clock[0] = float(i)
            item = mutation(f"record-{rng.randrange(25)}")
            parents = frozenset(
                candidate.mutation_id
                for candidate in rng.sample(
                    expected, k=min(len(expected), rng.randrange(3))
                )
            )
            scope, priority, deadline = (
                f"lane-{rng.randrange(5)}",
                rng.randrange(-5, 5),
                rng.randrange(120),
            )
            store.enqueue(
                item,
                depends_on=parents,
                scope=scope,
                priority=priority,
                not_before=deadline,
            )
            expected.append(
                QueueItem(
                    position=i + 1,
                    mutation_id=item.mutation_id,
                    domain=(item.entity, item.entity_id),
                    scope=scope,
                    priority=priority,
                    not_before=deadline,
                    enqueued_at=clock[0],
                    depends_on=parents,
                    quarantined=(i % 13 == 0),
                )
            )
        for index, item in enumerate(expected):
            if item.quarantined:
                store.quarantine(item.mutation_id, reason="test hold")
            elif index % 4 == 0:
                status = "applied" if index % 8 == 0 else "conflict"
                store.acknowledge(
                    [MutationResult(mutation_id=item.mutation_id, status=status)]
                )
                if status == "applied":
                    applied.add(item.mutation_id)
        unresolved = [
            item
            for index, item in enumerate(expected)
            if item.quarantined or index % 4 != 0
        ]
        chosen = select_batch(
            unresolved, now=clock[0], limit=15, applied=applied, policy=policy
        )
        assert ids(store._prepare_dispatch(15)[0]) == [
            item.mutation_id for item in chosen
        ]
