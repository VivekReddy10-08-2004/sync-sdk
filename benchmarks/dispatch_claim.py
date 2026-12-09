"""Measure SQLite dispatch claims on deterministic file-backed outboxes."""

import argparse
import json
import math
import resource
import sqlite3
import statistics
import tempfile
import time
import tracemalloc
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID

import httpx
from environment import collect_environment

from sync_sdk import Mutation, SQLiteStore
from sync_sdk.adapters.http import HTTPTransport

METADATA_SQL = (
    "SELECT position, mutation_id, entity, entity_id, scope, priority, "
    "not_before, enqueued_at, status FROM outbox "
    "WHERE status IN ('pending', 'quarantined') ORDER BY position"
)


def latency(samples):
    ordered = sorted(samples)
    return {
        "p50": statistics.median(ordered),
        **{f"p{p}": ordered[math.ceil(len(ordered) * p / 100) - 1] for p in (95, 99)},
        "samples": samples,
    }


def populate(store, backlog, width, workload):
    payload = {"text": "x" * width}
    stamp = datetime(2026, 1, 1, tzinfo=UTC)
    root = str(UUID(int=1))

    def rows():
        for index in range(1, backlog + 1):
            item = Mutation(
                mutation_id=UUID(int=index),
                client_id=store.client_id,
                entity="item",
                entity_id=str(index),
                operation="create",
                created_at=stamp,
                payload=payload,
            )
            yield (
                str(item.mutation_id),
                item.model_dump_json(),
                "item",
                str(index),
                "item",
                10 if index == 1 and workload == "blocked" else 0,
            )

    with store.db:
        store.db.executemany(
            "INSERT INTO outbox (mutation_id, body, entity, entity_id, scope, not_before) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            rows(),
        )
        if workload == "blocked":
            store.db.executemany(
                "INSERT INTO outbox_dependencies (mutation_id, depends_on) VALUES (?, ?)",
                ((str(UUID(int=index)), root) for index in range(2, backlog // 2 + 1)),
            )


def measure(store, fitting_prefix, batch_size, workload, backlog, repeats, width):
    start_id = 1 if workload == "independent" else backlog // 2 + 1
    expected = list(range(start_id, start_id + batch_size))
    raw_times = []
    enqueue_times = []
    for sample in range(repeats):
        start = time.perf_counter_ns()
        claimed, _, _, held = store._prepare_dispatch(batch_size, fitting_prefix)
        raw_times.append((time.perf_counter_ns() - start) / 1e6)
        assert not held and [item.mutation_id.int for item in claimed] == expected
        item = Mutation(
            mutation_id=UUID(int=backlog + sample + 1),
            client_id=store.client_id,
            entity="item",
            entity_id=f"producer-{sample}",
            operation="create",
            created_at=datetime(2026, 1, 1, tzinfo=UTC),
            payload={"text": "x" * width},
        )
        start = time.perf_counter_ns()
        store.enqueue(item)
        enqueue_times.append((time.perf_counter_ns() - start) / 1e6)

    queries = []
    counts = {
        "body_rows": 0,
        "body_utf8_bytes": 0,
        "metadata_rows": 0,
        "dependency_rows": 0,
    }

    def trace(sql):
        queries.append((time.perf_counter_ns(), sql))

    def observe(cursor, values):
        row = sqlite3.Row(cursor, values)
        columns = row.keys()
        if "body" in columns:
            counts["body_rows"] += 1
            counts["body_utf8_bytes"] += len(row["body"].encode("utf-8"))
        if "enqueued_at" in columns:
            counts["metadata_rows"] += 1
        if "depends_on" in columns:
            counts["dependency_rows"] += 1
        return row

    store.db.set_trace_callback(trace)
    store.db.row_factory = observe
    store._prepare_dispatch(batch_size, fitting_prefix)
    finished = time.perf_counter_ns()
    store.db.row_factory = sqlite3.Row
    store.db.set_trace_callback(None)

    tracemalloc.start()
    store._prepare_dispatch(batch_size, fitting_prefix)
    _, allocation = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    assert queries[0][1] == "BEGIN IMMEDIATE" and queries[-1][1] == "COMMIT"

    return {
        "batch_size": batch_size,
        "claim_ms": latency(raw_times),
        "enqueue_ms": latency(enqueue_times),
        "claim_items_per_second": batch_size / (statistics.mean(raw_times) / 1000),
        "sql_statements": len(queries),
        "begin_to_first_read_ms": (queries[1][0] - queries[0][0]) / 1e6,
        "first_read_through_commit_ms": (finished - queries[1][0]) / 1e6,
        **counts,
        "peak_python_allocation_bytes": allocation,
        "peak_process_rss_native_units": resource.getrusage(
            resource.RUSAGE_SELF
        ).ru_maxrss,
        "correctness": True,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--backlogs", nargs="+", type=int, default=[1000, 4000, 20_000, 100_000]
    )
    parser.add_argument("--widths", nargs="+", type=int, default=[1024, 4096, 16384])
    parser.add_argument(
        "--workloads",
        nargs="+",
        choices=("independent", "blocked"),
        default=["independent", "blocked"],
    )
    parser.add_argument("--trials", type=int, default=3)
    parser.add_argument("--repeats", type=int, default=7)
    parser.add_argument("--label", required=True)
    args = parser.parse_args()
    if (
        min(args.backlogs) < 200
        or min(args.widths) < 1
        or min(args.trials, args.repeats) < 1
    ):
        parser.error(
            "Backlogs must be at least 200 and widths, trials and repeats positive"
        )

    print(
        json.dumps({"label": args.label, "environment": collect_environment()}),
        flush=True,
    )
    with tempfile.TemporaryDirectory(prefix="dispatch-claim-") as directory:
        path = Path(directory) / "device.db"
        http = httpx.AsyncClient()
        fitting_prefix = HTTPTransport(
            http, max_request_bytes=4 * 1024 * 1024
        ).fitting_prefix
        for backlog in args.backlogs:
            for width in args.widths:
                for workload in args.workloads:
                    for trial in range(args.trials):
                        with SQLiteStore(
                            path, client_id="measure", clock=lambda: 0
                        ) as store:
                            assert (
                                store.db.execute("PRAGMA journal_mode").fetchone()[0]
                                == "wal"
                            )
                            assert (
                                store.db.execute("PRAGMA synchronous").fetchone()[0]
                                == 2
                            )
                            populate(store, backlog, width, workload)
                            for batch_size in (1, 100):
                                if batch_size == 100:
                                    # Interleaved enqueue samples continue using fresh IDs.
                                    backlog_in_store = store.db.execute(
                                        "SELECT COUNT(*) FROM outbox"
                                    ).fetchone()[0]
                                    with store.db:
                                        store.db.execute(
                                            "DELETE FROM outbox WHERE position>?",
                                            (backlog,),
                                        )
                                    assert backlog_in_store == backlog + args.repeats
                                report = measure(
                                    store,
                                    fitting_prefix,
                                    batch_size,
                                    workload,
                                    backlog,
                                    args.repeats,
                                    width,
                                )
                                report.update(
                                    {
                                        "label": args.label,
                                        "trial": trial,
                                        "backlog": backlog,
                                        "payload_content_bytes": width,
                                        "workload": workload,
                                        "db_bytes": path.stat().st_size,
                                        "wal_bytes": Path(f"{path}-wal").stat().st_size,
                                        "metadata_plan": [
                                            row[3]
                                            for row in store.db.execute(
                                                f"EXPLAIN QUERY PLAN {METADATA_SQL}"
                                            )
                                        ],
                                        "selected_payload_plan": [
                                            row[3]
                                            for row in store.db.execute(
                                                "EXPLAIN QUERY PLAN SELECT body FROM outbox WHERE position IN (?, ?)",
                                                (1, 2),
                                            )
                                        ],
                                    }
                                )
                                print(json.dumps(report), flush=True)
                        path.unlink()


if __name__ == "__main__":
    main()
