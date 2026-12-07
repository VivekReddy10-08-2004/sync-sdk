import asyncio
import sqlite3
from datetime import UTC, datetime
from uuid import uuid4

import httpx
import pytest

from sync_sdk import (
    ForeignKey,
    Mutation,
    MutationResult,
    QueueFull,
    SchedulingPolicy,
    SQLiteStore,
    SyncClient,
)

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
        assert store._get("outbox_schema") == "5"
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
