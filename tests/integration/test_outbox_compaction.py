import asyncio
import hashlib
import sqlite3
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from sync_sdk import (
    CompactionResult,
    ForeignKey,
    Mutation,
    MutationResult,
    RecoveryRequired,
    SnapshotDescriptor,
    SnapshotPage,
    SnapshotRecord,
    SQLiteStore,
    SyncClient,
    snapshot_checksum,
)

pytestmark = pytest.mark.asyncio


def make_mutation(entity_id="one", client_id="a", **kwargs):
    return Mutation(
        mutation_id=kwargs.pop("mutation_id", uuid4()),
        client_id=client_id,
        entity=kwargs.pop("entity", "task"),
        entity_id=entity_id,
        operation=kwargs.pop("operation", "create"),
        created_at=kwargs.pop("created_at", datetime.now(UTC)),
        **kwargs,
    )


def make_result(item, status="applied", **kwargs):
    return MutationResult(mutation_id=item.mutation_id, status=status, **kwargs)


async def test_compact_acknowledged_validates_arguments_and_never_runs_automatically(
    tmp_path,
):
    path = tmp_path / "local.db"
    with SQLiteStore(path, client_id="a") as store:
        for bad_max in (0, -1, True, False):
            with pytest.raises(ValueError, match="max_rows"):
                store.compact_acknowledged(max_rows=bad_max)
        for bad_pos in (-1, True, False):
            with pytest.raises(ValueError, match="after_position"):
                store.compact_acknowledged(after_position=bad_pos)

        assert store.compact_acknowledged() == CompactionResult(0, 0, 0)
        assert store.compact_acknowledged(after_position=5) == CompactionResult(0, 0, 5)

        item = make_mutation("one")
        store.enqueue(item)
        store._prepare_dispatch(1)
        store.acknowledge([make_result(item, server_version=1)])
        with store.db:
            store._set("cursor", "17")

        # Enqueue, dispatch, ack, and reopen never compact automatically.
        row = store.db.execute(
            "SELECT body, compacted_body_sha256, compacted_operation "
            "FROM outbox WHERE mutation_id=?",
            (str(item.mutation_id),),
        ).fetchone()
        assert row["body"] == item.model_dump_json()
        assert row["compacted_body_sha256"] is None
        assert row["compacted_operation"] is None

    with SQLiteStore(path, client_id="a") as reopened:
        assert reopened.db.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal"
        assert reopened.db.execute("PRAGMA synchronous").fetchone()[0] == 2  # FULL
        row = reopened.db.execute(
            "SELECT body, compacted_body_sha256, compacted_operation "
            "FROM outbox WHERE mutation_id=?",
            (str(item.mutation_id),),
        ).fetchone()
        assert row["body"] == item.model_dump_json()
        assert row["compacted_body_sha256"] is None
        assert row["compacted_operation"] is None

        res = reopened.compact_acknowledged()
        assert res == CompactionResult(1, 1, 1)
        assert reopened.cursor == 17  # Server replay cursor untouched.


async def test_compact_acknowledged_eligible_vs_protected_states(tmp_path):
    now = [100.0]
    with SQLiteStore(
        tmp_path / "local.db", client_id="a", clock=lambda: now[0]
    ) as store:
        applied_ok = make_mutation("applied-ok", payload={"n": 1})
        conflict_ok = make_mutation("conflict-ok", operation="update", base_version=1)
        rejected_ok = make_mutation("rejected-ok", operation="delete", base_version=1)
        pending_m = make_mutation("pending")
        deferred_m = make_mutation("deferred")
        claimed_m = make_mutation("claimed")
        quarantined_m = make_mutation("quarantined")
        cancelled_m = make_mutation("cancelled")
        flagged_loss_m = make_mutation("flagged-loss")
        no_version_m = make_mutation("no-version")
        bad_result_json_m = make_mutation("bad-result-json")
        wrong_id_result_m = make_mutation("wrong-id-result")
        wrong_status_result_m = make_mutation("wrong-status-result")
        unbackfilled_m = make_mutation("unbackfilled")

        all_items = [
            applied_ok,
            conflict_ok,
            rejected_ok,
            pending_m,
            deferred_m,
            claimed_m,
            quarantined_m,
            cancelled_m,
            flagged_loss_m,
            no_version_m,
            bad_result_json_m,
            wrong_id_result_m,
            wrong_status_result_m,
            unbackfilled_m,
        ]
        for item in all_items:
            store.enqueue(item)

        store.defer([deferred_m.mutation_id], until=200.0, error="retry later")
        store.mark_dispatched([claimed_m.mutation_id])
        store.quarantine(quarantined_m.mutation_id, reason="held")
        store.cancel(cancelled_m.mutation_id)

        store.acknowledge(
            [
                make_result(applied_ok, status="applied", server_version=5),
                make_result(conflict_ok, status="conflict", message="version conflict"),
                make_result(rejected_ok, status="rejected", message="bad request"),
                make_result(flagged_loss_m, status="applied", server_version=2),
                make_result(no_version_m, status="applied", server_version=None),
                make_result(unbackfilled_m, status="applied", server_version=1),
            ]
        )
        with store.db:
            store._set(
                "recovery_potential_data_loss", f'["{flagged_loss_m.mutation_id}"]'
            )
            store.db.execute(
                "UPDATE outbox SET status='applied', result='{not-json' "
                "WHERE mutation_id=?",
                (str(bad_result_json_m.mutation_id),),
            )
            store.db.execute(
                "UPDATE outbox SET status='applied', result=? WHERE mutation_id=?",
                (
                    make_result(
                        pending_m, status="applied", server_version=1
                    ).model_dump_json(),
                    str(wrong_id_result_m.mutation_id),
                ),
            )
            store.db.execute(
                "UPDATE outbox SET status='applied', result=? WHERE mutation_id=?",
                (
                    make_result(
                        wrong_status_result_m, status="conflict", message="mismatch"
                    ).model_dump_json(),
                    str(wrong_status_result_m.mutation_id),
                ),
            )
            store.db.execute(
                "UPDATE outbox SET entity=NULL, entity_id=NULL WHERE mutation_id=?",
                (str(unbackfilled_m.mutation_id),),
            )

        res = store.compact_acknowledged(max_rows=100, after_position=0)
        assert res.rows_compacted == 3
        assert res.rows_examined == 9
        assert res.last_examined_position == 14

        rows = {
            row["mutation_id"]: row
            for row in store.db.execute(
                "SELECT mutation_id, body, compacted_body_sha256, "
                "compacted_operation, result FROM outbox"
            )
        }

        for eligible in (applied_ok, conflict_ok, rejected_ok):
            row = rows[str(eligible.mutation_id)]
            expected_sha = hashlib.sha256(
                eligible.model_dump_json().encode("utf-8")
            ).digest()
            assert row["body"] == ""
            assert row["compacted_body_sha256"] == expected_sha
            assert row["compacted_operation"] == eligible.operation
            assert row["result"] is not None

        protected = [
            pending_m,
            deferred_m,
            claimed_m,
            quarantined_m,
            cancelled_m,
            flagged_loss_m,
            no_version_m,
            bad_result_json_m,
            wrong_id_result_m,
            wrong_status_result_m,
            unbackfilled_m,
        ]
        for item in protected:
            row = rows[str(item.mutation_id)]
            assert row["body"] == item.model_dump_json()
            assert row["compacted_body_sha256"] is None
            assert row["compacted_operation"] is None

        # Repeating a committed sweep cannot remove additional evidence.
        repeat = store.compact_acknowledged(max_rows=100, after_position=0)
        assert repeat.rows_compacted == 0
        assert repeat.rows_examined == 6


async def test_compact_acknowledged_dependency_and_diagnostics_parity(tmp_path):
    with SQLiteStore(
        tmp_path / "local.db", client_id="a", clock=lambda: 100.0
    ) as store:
        store.register_entity(
            name="order", foreign_keys=(ForeignKey(("customer_id",), "customer"),)
        )
        cust_applied = make_mutation("c-ok", entity="customer", payload={"id": "c-ok"})
        cust_rejected = make_mutation(
            "c-rej", entity="customer", payload={"id": "c-rej"}
        )
        root_conflict = make_mutation("root-conflict")
        store.enqueue(cust_applied)
        store.enqueue(cust_rejected)
        store.enqueue(root_conflict)

        # Inferred dependency on cust_applied (becomes eligible after ack).
        order_ready = make_mutation(
            "o-ready",
            entity="order",
            payload={"id": "o-ready", "customer_id": "c-ok"},
        )
        # Inferred dependency on cust_rejected (stays blocked).
        order_blocked_inferred = make_mutation(
            "o-blocked",
            entity="order",
            payload={"id": "o-blocked", "customer_id": "c-rej"},
        )
        # Explicit dependency on root_conflict (stays blocked).
        explicit_blocked = make_mutation("exp-blocked")

        store.enqueue(order_ready)
        store.enqueue(order_blocked_inferred)
        store.enqueue(explicit_blocked, depends_on=[root_conflict.mutation_id])

        store.acknowledge(
            [
                make_result(cust_applied, status="applied", server_version=1),
                make_result(
                    cust_rejected, status="rejected", message="invalid customer"
                ),
                make_result(
                    root_conflict, status="conflict", message="conflict reason"
                ),
            ]
        )

        before_results = store.results()
        before_blocked = store.blocked()
        before_diagnostics = store.diagnostics()
        before_summary = store.summary()
        before_pending = [m.mutation_id for m in store.pending(10)]

        compacted = store.compact_acknowledged()
        assert compacted == CompactionResult(3, 3, 3)

        assert store.results() == before_results
        assert store.blocked() == before_blocked
        assert store.diagnostics() == before_diagnostics
        assert store.summary() == before_summary
        assert [m.mutation_id for m in store.pending(10)] == before_pending

        # Future dependent can reference a compacted applied prerequisite.
        future_ok = make_mutation("future-ok")
        store.enqueue(future_ok, depends_on=[cust_applied.mutation_id])
        assert future_ok.mutation_id in [m.mutation_id for m in store.pending(10)]

        # Future dependent on compacted conflict/rejected prerequisite is refused.
        with pytest.raises(ValueError, match="will never be applied"):
            store.enqueue(
                make_mutation("bad-1"), depends_on=[root_conflict.mutation_id]
            )
        with pytest.raises(ValueError, match="will never be applied"):
            store.enqueue(
                make_mutation("bad-2"), depends_on=[cust_rejected.mutation_id]
            )


async def test_compact_acknowledged_chunked_sweep_and_rollback_on_fault(tmp_path):
    path = tmp_path / "chunked.db"
    with SQLiteStore(path, client_id="a") as store:
        behind_pending = make_mutation("behind")
        skip_no_ver = make_mutation("skip-no-ver")
        ok_1 = make_mutation("ok-1")
        ok_2 = make_mutation("ok-2")
        for item in (behind_pending, skip_no_ver, ok_1, ok_2):
            store.enqueue(item)
        store.acknowledge(
            [
                make_result(skip_no_ver, status="applied", server_version=None),
                make_result(ok_1, status="applied", server_version=1),
                make_result(ok_2, status="applied", server_version=2),
            ]
        )

        # First chunk examines (skip_no_ver, ok_1): skips skip_no_ver, compacts ok_1.
        first = store.compact_acknowledged(max_rows=2, after_position=0)
        assert first == CompactionResult(2, 1, 3)

        # Acknowledge behind_pending (pos 1) behind the maintenance cursor (3).
        store.acknowledge(
            [make_result(behind_pending, status="applied", server_version=1)]
        )

        # Continue chunked sweep from cursor=3 -> examines ok_2 only.
        second = store.compact_acknowledged(
            max_rows=2, after_position=first.last_examined_position
        )
        assert second == CompactionResult(1, 1, 4)
        assert store.compact_acknowledged(
            max_rows=2, after_position=second.last_examined_position
        ) == CompactionResult(0, 0, 4)

        # Restart sweep from 0 catches behind_pending (pos 1) and re-skips skip_no_ver.
        restart = store.compact_acknowledged(max_rows=2, after_position=0)
        assert restart == CompactionResult(2, 1, 2)

    # Reopen and verify mixed full + compacted rows persist cleanly.
    with SQLiteStore(path, client_id="a") as reopened:
        rows = {
            row["mutation_id"]: row["body"]
            for row in reopened.db.execute("SELECT mutation_id, body FROM outbox")
        }
        assert rows[str(behind_pending.mutation_id)] == ""
        assert rows[str(ok_1.mutation_id)] == ""
        assert rows[str(ok_2.mutation_id)] == ""
        assert rows[str(skip_no_ver.mutation_id)] == skip_no_ver.model_dump_json()

    # Simulated crash / abort mid-transaction rolls back the entire batch.
    crash_path = tmp_path / "crash.db"
    with SQLiteStore(crash_path, client_id="a") as store:
        m1, m2, m3 = make_mutation("m1"), make_mutation("m2"), make_mutation("m3")
        for item in (m1, m2, m3):
            store.enqueue(item)
            store.acknowledge([make_result(item, status="applied", server_version=1)])
        with store.db:
            store.db.execute(
                f"""
                CREATE TRIGGER abort_mid_compaction
                BEFORE UPDATE ON outbox
                WHEN NEW.mutation_id = '{m2.mutation_id}' AND NEW.body = ''
                BEGIN
                    SELECT RAISE(ABORT, 'simulated crash before commit');
                END
                """
            )
        with pytest.raises(sqlite3.IntegrityError, match="simulated crash"):
            store.compact_acknowledged(max_rows=10, after_position=0)

    with SQLiteStore(crash_path, client_id="a") as reopened:
        for item in (m1, m2, m3):
            row = reopened.db.execute(
                "SELECT body, compacted_body_sha256, compacted_operation "
                "FROM outbox WHERE mutation_id=?",
                (str(item.mutation_id),),
            ).fetchone()
            assert row["body"] == item.model_dump_json()
            assert row["compacted_body_sha256"] is None
            assert row["compacted_operation"] is None
        with reopened.db:
            reopened.db.execute("DROP TRIGGER abort_mid_compaction")
        assert reopened.compact_acknowledged(max_rows=10) == CompactionResult(3, 3, 3)


async def test_compact_acknowledged_async_worker_and_concurrent_operations(tmp_path):
    path = tmp_path / "concurrent.db"
    records = [
        SnapshotRecord(entity="task", entity_id="snap", payload={"v": 1}, version=1)
    ]
    descriptor = SnapshotDescriptor(
        snapshot_id="snap-1",
        epoch="epoch-2",
        high_water=5,
        projection="proj",
        record_count=1,
        checksum=snapshot_checksum(records),
        expires_at=datetime.now(UTC) + timedelta(minutes=5),
    )
    page = SnapshotPage(
        snapshot_id=descriptor.snapshot_id,
        page_token=None,
        next_page_token=None,
        records=records,
        checksum=snapshot_checksum(records),
    )

    class DummyTransport:
        pass

    with SQLiteStore(path, client_id="a") as store:
        client = SyncClient(store, DummyTransport())
        applied = [make_mutation(f"init-{i}") for i in range(6)]
        for item in applied:
            store.enqueue(item)
            store.acknowledge([make_result(item, status="applied", server_version=1)])

        # Run worker-serialized compaction concurrently with enqueue_async & acknowledge.
        to_ack = make_mutation("ack-me")
        store.enqueue(to_ack)

        async def run_sweeps():
            first = await store.compact_acknowledged_async(max_rows=2, after_position=0)
            second = await store.run_async(
                "compact_acknowledged",
                max_rows=2,
                after_position=first.last_examined_position,
            )
            return first, second

        async def run_enqueues():
            created = []
            for i in range(4):
                created.append(
                    await client.enqueue_async(
                        entity="task", entity_id=f"live-{i}", operation="create"
                    )
                )
            return created

        async def run_ack():
            await store.run_async(
                "acknowledge", [make_result(to_ack, status="applied", server_version=1)]
            )

        (first, second), created, _ = await asyncio.gather(
            run_sweeps(), run_enqueues(), run_ack()
        )
        assert first.rows_compacted == 2
        assert second.rows_compacted == 2

        # Compete foreground compact_acknowledged against worker promote_snapshot.
        store.require_recovery(
            RecoveryRequired(
                "epoch_changed",
                client_epoch="epoch-1",
                server_epoch="epoch-2",
                cursor=1,
                high_water=5,
            )
        )
        store.begin_snapshot(descriptor, descriptor.projection)
        store.apply_snapshot_page(page)

        worker_task = asyncio.create_task(
            store.run_async("promote_snapshot", descriptor)
        )
        await asyncio.sleep(0)
        fg_result = store.compact_acknowledged(10, 0)
        await worker_task
        # If promotion wins the write lock, its loss markers protect all remaining bodies.
        assert fg_result.rows_compacted in (0, 3)
        assert set(store.recovery_potential_data_loss) == {
            str(item.mutation_id) for item in [*applied, to_ack]
        }
        assert store.epoch == "epoch-2"
        assert store.cursor == 5
        assert len(store.pending(10)) == len(created)


async def test_outbox_compaction_benchmark_smoke():
    from benchmarks.outbox_compaction import run_benchmark_suite

    report = await asyncio.to_thread(
        run_benchmark_suite,
        seed=7,
        record_count=4,
        intervals=2,
        edits_per_interval=4,
        payload_bytes=256,
        large_intervals=2,
        large_edits_per_interval=2,
        large_payload_bytes=2048,
        compaction_max_rows=4,
    )
    assert report["passed"] is True
    assert "hardware" in report["environment"]
    assert "software" in report["environment"]
    for case_name in ("repeated_edits_realistic", "repeated_edits_large_payload"):
        case = report["cases"][case_name]
        baseline = case["baseline"]
        compaction = case["compaction"]
        assert baseline["audit"]["passed"] is True
        assert compaction["audit"]["passed"] is True
        assert baseline["final_storage"]["live_payload_bytes"] > 0
        assert compaction["final_storage"]["live_payload_bytes"] == 0
        assert compaction["final_storage"]["compacted_rows"] > 0
        assert "live_page_bytes" in compaction["final_storage"]
        assert "p99" in compaction["enqueue_latency_ms"]
        assert "p99" in compaction["commit_to_dispatch_ms"]
        vacuum = compaction["offline_vacuum"]
        assert vacuum["bytes_reclaimed"] >= 0
        assert vacuum["after_freelist_count"] == 0
        assert vacuum["after_page_count"] <= vacuum["before_page_count"]


async def test_sqlite_full_preserves_preexisting_queue_after_reopen(tmp_path):
    db = tmp_path / "full.db"
    first = make_mutation("durable")
    with SQLiteStore(db, client_id="a") as store:
        store.enqueue(first)
        pages = store.db.execute("PRAGMA page_count").fetchone()[0]
        store.db.execute(f"PRAGMA max_page_count={pages}")
        with pytest.raises(sqlite3.OperationalError) as error:
            store.enqueue(make_mutation("overflow", payload={"blob": "x" * 500_000}))
        assert error.value.sqlite_errorcode == sqlite3.SQLITE_FULL
    with SQLiteStore(db, client_id="a") as reopened:
        assert reopened.pending(10) == [first]
        assert reopened.db.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
