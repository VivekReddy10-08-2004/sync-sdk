"""Isolated paired benchmark for local SQLite outbox compaction vs. full history."""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import random
import resource
import shutil
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time
from contextlib import suppress
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

if str(Path(__file__).resolve().parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).resolve().parent))

from environment import collect_environment
from worker_dispatch import MeasuredStore, completed

from sync_sdk import (
    Change,
    ChangeBatch,
    Mutation,
    MutationResult,
    SQLiteStore,
    SyncClient,
    SyncReport,
)

CLIENT_ID = "compaction-benchmark"


def _percentile(ordered: list[float], pct: float) -> float:
    if not ordered:
        return 0.0
    index = max(0, min(len(ordered) - 1, math.ceil(len(ordered) * pct) - 1))
    return ordered[index]


def _latency_summary(samples: list[float]) -> dict[str, float]:
    if not samples:
        return {"count": 0, "mean": 0.0, "p50": 0.0, "p95": 0.0, "p99": 0.0, "max": 0.0}
    ordered = sorted(samples)
    return {
        "count": len(ordered),
        "mean": statistics.fmean(ordered),
        "p50": statistics.median(ordered),
        "p95": _percentile(ordered, 0.95),
        "p99": _percentile(ordered, 0.99),
        "max": ordered[-1],
    }


class ScriptedServerTransport:
    """In-memory authoritative transport tracking per-record state and dispatch timing."""

    def __init__(
        self,
        store: MeasuredStore,
        server_state: dict[str, Any] | None = None,
    ):
        self.store = store
        state = server_state or {}
        self.records: dict[str, dict[str, Any]] = dict(state.get("records", {}))
        self.changes: list[dict[str, Any]] = list(state.get("changes", []))
        self.sequence: int = int(state.get("sequence", 0))
        self.dispatch_samples_ms: list[float] = []
        self.acknowledged: asyncio.Queue[SyncReport] = asyncio.Queue()

    def export_state(self) -> dict[str, Any]:
        return {
            "records": self.records,
            "changes": self.changes,
            "sequence": self.sequence,
        }

    async def push(self, batch: list[Mutation]) -> list[MutationResult]:
        dispatch_ns = time.perf_counter_ns()
        results: list[MutationResult] = []
        now = datetime.now(UTC)
        for mutation in batch:
            commit_ns = self.store.committed.pop(mutation.mutation_id)
            self.dispatch_samples_ms.append((dispatch_ns - commit_ns) / 1e6)
            existing = self.records.get(mutation.entity_id)
            next_version = (existing["version"] if existing else 0) + 1
            if mutation.operation == "delete":
                self.records.pop(mutation.entity_id, None)
            else:
                self.records[mutation.entity_id] = {
                    "payload": dict(mutation.payload),
                    "version": next_version,
                }
            self.sequence += 1
            self.changes.append(
                {
                    "sequence": self.sequence,
                    "entity": mutation.entity,
                    "entity_id": mutation.entity_id,
                    "operation": mutation.operation,
                    "payload": dict(mutation.payload),
                    "version": next_version,
                    "created_at": now.isoformat(),
                }
            )
            results.append(
                MutationResult(
                    mutation_id=mutation.mutation_id,
                    status="applied",
                    server_version=next_version,
                )
            )
        return results

    async def pull(self, cursor: int, limit: int) -> ChangeBatch:
        # This scripted feed is contiguous and one-based, including after restart.
        page = [
            Change.model_validate(item)
            for item in self.changes[cursor : cursor + limit]
        ]
        next_cursor = page[-1].sequence if page else cursor
        return ChangeBatch(
            changes=page,
            cursor=next_cursor,
            has_more=cursor + len(page) < self.sequence,
        )


class MeasuredClient(SyncClient):
    def __init__(self, store: MeasuredStore, transport: ScriptedServerTransport):
        super().__init__(
            store,
            transport=transport,
            batch_size=32,
            max_batches=8,
            backoff_base=0.05,
            backoff_cap=0.25,
            jitter=lambda: 0,
        )
        self.link = transport

    async def sync_once(self) -> SyncReport:
        report = await super().sync_once()
        self.link.acknowledged.put_nowait(report)
        return report


def sample_storage_metrics(db_path: Path, store: SQLiteStore) -> dict[str, int]:
    """Capture row counts, live payload bytes, SQLite page metrics, and file sizes."""
    wal_path = Path(f"{db_path}-wal")
    main_db_bytes = db_path.stat().st_size if db_path.exists() else 0
    wal_bytes = wal_path.stat().st_size if wal_path.exists() else 0
    page_count = int(store.db.execute("PRAGMA page_count").fetchone()[0])
    page_size = int(store.db.execute("PRAGMA page_size").fetchone()[0])
    freelist_count = int(store.db.execute("PRAGMA freelist_count").fetchone()[0])
    live_page_bytes = (page_count - freelist_count) * page_size

    counts = store.db.execute(
        "SELECT "
        "COUNT(*), "
        "SUM(CASE WHEN status='pending' THEN 1 ELSE 0 END), "
        "SUM(CASE WHEN status='quarantined' THEN 1 ELSE 0 END), "
        "SUM(CASE WHEN compacted_body_sha256 IS NOT NULL AND compacted_operation IS NOT NULL THEN 1 ELSE 0 END), "
        "COUNT(result), "
        "COALESCE(SUM(LENGTH(CAST(body AS BLOB))), 0), "
        "COALESCE(SUM(LENGTH(CAST(result AS BLOB))), 0) "
        "FROM outbox"
    ).fetchone()
    dep_rows, dep_bytes = store.db.execute(
        "SELECT COUNT(*), COALESCE(SUM(length(mutation_id) + length(depends_on) + length(kind)), 0) "
        "FROM outbox_dependencies"
    ).fetchone()
    return {
        "main_db_bytes": main_db_bytes,
        "wal_bytes": wal_bytes,
        "filesystem_total_bytes": main_db_bytes + wal_bytes,
        "page_count": page_count,
        "page_size": page_size,
        "freelist_count": freelist_count,
        "live_page_bytes": live_page_bytes,
        "outbox_rows": int(counts[0] or 0),
        "pending_rows": int(counts[1] or 0),
        "held_rows": int(counts[2] or 0),
        "compacted_rows": int(counts[3] or 0),
        "result_rows": int(counts[4] or 0),
        "dependency_rows": dep_rows,
        "live_dependency_bytes": dep_bytes,
        "live_payload_bytes": int(counts[5] or 0),
        "live_result_bytes": int(counts[6] or 0),
    }


def _make_payload(rng: random.Random, target_bytes: int, seq: int) -> dict[str, Any]:
    filler_len = max(16, target_bytes - 96)
    alphabet = "abcdefghijklmnopqrstuvwxyz0123456789"
    blob = "".join(rng.choice(alphabet) for _ in range(filler_len))
    return {
        "seq": seq,
        "updated_tag": f"rev-{seq}",
        "note": blob,
    }


async def _run_phase(
    *,
    db_path: Path,
    mode: str,
    seed: int,
    record_count: int,
    edits_per_interval: int,
    payload_bytes: int,
    compaction_max_rows: int,
    interval_start: int,
    interval_end: int,
    server_state: dict[str, Any] | None,
    maintenance_cursor: int,
    total_prior_mutations: int,
) -> dict[str, Any]:
    rng = random.Random(seed + interval_start * 1009)
    enqueue_latencies_ms: list[float] = []
    compaction_durations_ms: list[float] = []
    compaction_rows_examined = 0
    compaction_rows_compacted = 0
    samples: list[dict[str, Any]] = []
    peak_disk_bytes = 0
    total_mutations = total_prior_mutations

    with MeasuredStore(db_path, client_id=CLIENT_ID) as store:
        transport = ScriptedServerTransport(store, server_state=server_state)
        client = MeasuredClient(store, transport)
        worker = asyncio.create_task(client.run(poll_interval=0.02))
        try:
            # Drain initial empty startup sync notification.
            await transport.acknowledged.get()

            for interval_idx in range(interval_start, interval_end):
                interval_start_ns = time.perf_counter_ns()
                for _ in range(edits_per_interval):
                    rec_idx = rng.randrange(record_count)
                    entity_id = f"rec-{rec_idx:03d}"
                    existing = store.get_record("item", entity_id)
                    op: Literal["create", "update"] = (
                        "create" if existing is None else "update"
                    )
                    payload = _make_payload(rng, payload_bytes, total_mutations + 1)

                    t0 = time.perf_counter_ns()
                    await client.enqueue_async(
                        entity="item",
                        entity_id=entity_id,
                        operation=op,
                        payload=payload,
                    )
                    enqueue_latencies_ms.append((time.perf_counter_ns() - t0) / 1e6)
                    total_mutations += 1

                # Wait until all enqueued mutations in this interval are pushed and acked.
                async with asyncio.timeout(30):
                    await completed(transport, edits_per_interval)

                if mode == "compaction":
                    c0 = time.perf_counter_ns()
                    examined_this_cycle = 0
                    compacted_this_cycle = 0
                    while True:
                        res = await store.compact_acknowledged_async(
                            max_rows=compaction_max_rows,
                            after_position=maintenance_cursor,
                        )
                        examined_this_cycle += res.rows_examined
                        compacted_this_cycle += res.rows_compacted
                        maintenance_cursor = res.last_examined_position
                        if res.rows_examined < compaction_max_rows:
                            break
                    comp_ms = (time.perf_counter_ns() - c0) / 1e6
                    compaction_durations_ms.append(comp_ms)
                    compaction_rows_examined += examined_this_cycle
                    compaction_rows_compacted += compacted_this_cycle

                interval_ms = (time.perf_counter_ns() - interval_start_ns) / 1e6
                metrics = sample_storage_metrics(db_path, store)
                peak_disk_bytes = max(
                    peak_disk_bytes, metrics["filesystem_total_bytes"]
                )
                samples.append(
                    {
                        "interval": interval_idx,
                        "interval_duration_ms": interval_ms,
                        **metrics,
                    }
                )
        finally:
            worker.cancel()
            with suppress(asyncio.CancelledError):
                await worker

        # End-of-phase audit.
        summary = store.summary()
        local_records = {
            f"rec-{idx:03d}": store.get_record("item", f"rec-{idx:03d}")
            for idx in range(record_count)
        }
        expected_records = {
            f"rec-{idx:03d}": transport.records.get(f"rec-{idx:03d}")
            for idx in range(record_count)
        }
        replication_ok = local_records == expected_records
        queue_drained = (
            store.pending_count() == 0
            and summary.quarantined == 0
            and summary.stalled == 0
        )
        results_ok = len(store.results()) == total_mutations
        cursor_ok = store.cursor == transport.sequence
        peak_memory_kib = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss

        return {
            "enqueue_latencies_ms": enqueue_latencies_ms,
            "dispatch_latencies_ms": transport.dispatch_samples_ms,
            "compaction_durations_ms": compaction_durations_ms,
            "compaction_rows_examined": compaction_rows_examined,
            "compaction_rows_compacted": compaction_rows_compacted,
            "samples": samples,
            "peak_disk_bytes": peak_disk_bytes,
            "peak_memory_kib": peak_memory_kib,
            "maintenance_cursor": maintenance_cursor,
            "total_mutations": total_mutations,
            "server_state": transport.export_state(),
            "audit": {
                "replication_correct": replication_ok,
                "queue_drained": queue_drained,
                "results_complete": results_ok,
                "cursor_matches": cursor_ok,
                "passed": replication_ok and queue_drained and results_ok and cursor_ok,
            },
        }


def _offline_vacuum_experiment(db_path: Path) -> dict[str, Any]:
    """Snapshot the compacted DB and measure offline VACUUM physical shrinkage."""
    snapshot_path = db_path.with_name(f"{db_path.stem}-vacuum-snapshot.db")
    shutil.copy2(db_path, snapshot_path)
    wal_path = Path(f"{db_path}-wal")
    if wal_path.exists():
        shutil.copy2(wal_path, Path(f"{snapshot_path}-wal"))

    with sqlite3.connect(snapshot_path) as conn:
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        before_bytes = snapshot_path.stat().st_size
        before_pages = int(conn.execute("PRAGMA page_count").fetchone()[0])
        before_free = int(conn.execute("PRAGMA freelist_count").fetchone()[0])
        t0 = time.perf_counter_ns()
        conn.execute("VACUUM")
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        vacuum_ms = (time.perf_counter_ns() - t0) / 1e6
        after_bytes = snapshot_path.stat().st_size
        after_pages = int(conn.execute("PRAGMA page_count").fetchone()[0])
        after_free = int(conn.execute("PRAGMA freelist_count").fetchone()[0])

    return {
        "before_vacuum_bytes": before_bytes,
        "after_vacuum_bytes": after_bytes,
        "bytes_reclaimed": before_bytes - after_bytes,
        "shrinkage_ratio": (
            (before_bytes - after_bytes) / before_bytes if before_bytes else 0.0
        ),
        "before_page_count": before_pages,
        "before_freelist_count": before_free,
        "after_page_count": after_pages,
        "after_freelist_count": after_free,
        "vacuum_duration_ms": vacuum_ms,
    }


def run_single_mode(
    *,
    work_dir: Path,
    mode: str,
    seed: int,
    record_count: int,
    intervals: int,
    edits_per_interval: int,
    payload_bytes: int,
    compaction_max_rows: int,
) -> dict[str, Any]:
    """Run one complete mode (baseline or compaction) including a process restart."""
    db_path = work_dir / f"{mode}.db"
    split = max(1, intervals // 2)

    t_start = time.perf_counter_ns()
    phase1 = asyncio.run(
        _run_phase(
            db_path=db_path,
            mode=mode,
            seed=seed,
            record_count=record_count,
            edits_per_interval=edits_per_interval,
            payload_bytes=payload_bytes,
            compaction_max_rows=compaction_max_rows,
            interval_start=0,
            interval_end=split,
            server_state=None,
            maintenance_cursor=0,
            total_prior_mutations=0,
        )
    )

    if split < intervals:
        state_file = work_dir / f"{mode}-restart-state.json"
        state_file.write_text(
            json.dumps(
                {
                    "db_path": str(db_path),
                    "mode": mode,
                    "seed": seed,
                    "record_count": record_count,
                    "edits_per_interval": edits_per_interval,
                    "payload_bytes": payload_bytes,
                    "compaction_max_rows": compaction_max_rows,
                    "interval_start": split,
                    "interval_end": intervals,
                    "server_state": phase1["server_state"],
                    "maintenance_cursor": phase1["maintenance_cursor"],
                    "total_prior_mutations": phase1["total_mutations"],
                }
            )
        )
        proc = subprocess.run(
            [
                sys.executable,
                str(Path(__file__).resolve()),
                "--phase-file",
                str(state_file),
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        phase2 = json.loads(proc.stdout)
    else:
        phase2 = {
            "enqueue_latencies_ms": [],
            "dispatch_latencies_ms": [],
            "compaction_durations_ms": [],
            "compaction_rows_examined": 0,
            "compaction_rows_compacted": 0,
            "samples": [],
            "peak_disk_bytes": 0,
            "peak_memory_kib": 0,
            "total_mutations": phase1["total_mutations"],
            "audit": phase1["audit"],
        }

    total_elapsed_s = (time.perf_counter_ns() - t_start) / 1e9
    enqueue_ms = phase1["enqueue_latencies_ms"] + phase2["enqueue_latencies_ms"]
    dispatch_ms = phase1["dispatch_latencies_ms"] + phase2["dispatch_latencies_ms"]
    comp_ms = phase1["compaction_durations_ms"] + phase2["compaction_durations_ms"]
    all_samples = phase1["samples"] + phase2["samples"]
    total_mutations = phase2["total_mutations"]

    result: dict[str, Any] = {
        "mode": mode,
        "total_mutations": total_mutations,
        "total_elapsed_seconds": total_elapsed_s,
        "throughput_mutations_per_second": (
            total_mutations / total_elapsed_s if total_elapsed_s > 0 else 0.0
        ),
        "enqueue_latency_ms": _latency_summary(enqueue_ms),
        "commit_to_dispatch_ms": _latency_summary(dispatch_ms),
        "compaction": {
            "duration_ms": _latency_summary(comp_ms),
            "total_duration_ms": sum(comp_ms),
            "rows_examined": (
                phase1["compaction_rows_examined"] + phase2["compaction_rows_examined"]
            ),
            "rows_compacted": (
                phase1["compaction_rows_compacted"]
                + phase2["compaction_rows_compacted"]
            ),
        },
        "peak_disk_bytes": max(phase1["peak_disk_bytes"], phase2["peak_disk_bytes"]),
        "peak_memory_kib": max(phase1["peak_memory_kib"], phase2["peak_memory_kib"]),
        "final_storage": all_samples[-1] if all_samples else {},
        "interval_samples": all_samples,
        "audit": {
            "phase1_passed": phase1["audit"]["passed"],
            "final": phase2["audit"],
            "passed": phase1["audit"]["passed"] and phase2["audit"]["passed"],
        },
    }
    if mode == "compaction":
        result["offline_vacuum"] = _offline_vacuum_experiment(db_path)
    return result


def run_benchmark_suite(
    *,
    seed: int = 42,
    record_count: int = 16,
    intervals: int = 6,
    edits_per_interval: int = 100,
    payload_bytes: int = 1024,
    large_intervals: int = 4,
    large_edits_per_interval: int = 40,
    large_payload_bytes: int = 16384,
    large_record_count: int | None = None,
    compaction_max_rows: int = 100,
) -> dict[str, Any]:
    """Run paired baseline vs. compaction benchmarks for standard and large payloads."""
    cases: list[dict[str, Any]] = [
        {
            "name": "repeated_edits_realistic",
            "seed": seed,
            "record_count": record_count,
            "intervals": intervals,
            "edits_per_interval": edits_per_interval,
            "payload_bytes": payload_bytes,
            "compaction_max_rows": compaction_max_rows,
        },
        {
            "name": "repeated_edits_large_payload",
            "seed": seed + 1,
            "record_count": large_record_count
            if large_record_count is not None
            else record_count,
            "intervals": large_intervals,
            "edits_per_interval": large_edits_per_interval,
            "payload_bytes": large_payload_bytes,
            "compaction_max_rows": compaction_max_rows,
        },
    ]

    results: dict[str, Any] = {}
    all_passed = True
    with tempfile.TemporaryDirectory(prefix="sync-sdk-compaction-bench-") as tmp:
        root = Path(tmp)
        for case in cases:
            case_dir = root / case["name"]
            case_dir.mkdir(parents=True, exist_ok=True)
            baseline = run_single_mode(
                work_dir=case_dir,
                mode="baseline",
                seed=case["seed"],
                record_count=case["record_count"],
                intervals=case["intervals"],
                edits_per_interval=case["edits_per_interval"],
                payload_bytes=case["payload_bytes"],
                compaction_max_rows=case["compaction_max_rows"],
            )
            compaction = run_single_mode(
                work_dir=case_dir,
                mode="compaction",
                seed=case["seed"],
                record_count=case["record_count"],
                intervals=case["intervals"],
                edits_per_interval=case["edits_per_interval"],
                payload_bytes=case["payload_bytes"],
                compaction_max_rows=case["compaction_max_rows"],
            )
            b_final = baseline["final_storage"]
            c_final = compaction["final_storage"]
            all_passed = (
                all_passed
                and baseline["audit"]["passed"]
                and compaction["audit"]["passed"]
            )
            results[case["name"]] = {
                "workload": case,
                "baseline": baseline,
                "compaction": compaction,
                "comparison": {
                    "live_payload_bytes_delta": (
                        c_final.get("live_payload_bytes", 0)
                        - b_final.get("live_payload_bytes", 0)
                    ),
                    "live_page_bytes_delta": (
                        c_final.get("live_page_bytes", 0)
                        - b_final.get("live_page_bytes", 0)
                    ),
                    "filesystem_total_bytes_delta": (
                        c_final.get("filesystem_total_bytes", 0)
                        - b_final.get("filesystem_total_bytes", 0)
                    ),
                },
            }

    return {
        "schema_version": 1,
        "environment": collect_environment(),
        "cases": results,
        "passed": all_passed,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--record-count", type=int, default=16)
    parser.add_argument("--intervals", type=int, default=6)
    parser.add_argument("--edits-per-interval", type=int, default=100)
    parser.add_argument("--payload-bytes", type=int, default=1024)
    parser.add_argument("--large-intervals", type=int, default=4)
    parser.add_argument("--large-edits-per-interval", type=int, default=40)
    parser.add_argument("--large-payload-bytes", type=int, default=16384)
    parser.add_argument("--large-record-count", type=int)
    parser.add_argument("--compaction-max-rows", type=int, default=100)
    parser.add_argument("--output", type=Path, help="Optional JSON output path")
    parser.add_argument("--phase-file", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()

    if args.phase_file is not None:
        cfg = json.loads(args.phase_file.read_text())
        phase_out = asyncio.run(
            _run_phase(
                db_path=Path(cfg["db_path"]),
                mode=cfg["mode"],
                seed=cfg["seed"],
                record_count=cfg["record_count"],
                edits_per_interval=cfg["edits_per_interval"],
                payload_bytes=cfg["payload_bytes"],
                compaction_max_rows=cfg["compaction_max_rows"],
                interval_start=cfg["interval_start"],
                interval_end=cfg["interval_end"],
                server_state=cfg["server_state"],
                maintenance_cursor=cfg["maintenance_cursor"],
                total_prior_mutations=cfg["total_prior_mutations"],
            )
        )
        print(json.dumps(phase_out))
        return

    report = run_benchmark_suite(
        seed=args.seed,
        record_count=args.record_count,
        intervals=args.intervals,
        edits_per_interval=args.edits_per_interval,
        payload_bytes=args.payload_bytes,
        large_intervals=args.large_intervals,
        large_edits_per_interval=args.large_edits_per_interval,
        large_payload_bytes=args.large_payload_bytes,
        large_record_count=args.large_record_count,
        compaction_max_rows=args.compaction_max_rows,
    )
    encoded = json.dumps(report, indent=2, sort_keys=True)
    if args.output is None:
        print(encoded)
    else:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(encoded + "\n")
    if not report["passed"]:
        raise SystemExit(2)


if __name__ == "__main__":
    main()
