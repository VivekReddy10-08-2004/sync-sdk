"""Measure the async SQLite enqueue path in a fresh process and outbox."""

import argparse
import asyncio
import json
import math
import resource
import statistics
import sys
import tempfile
import time
from collections import Counter
from pathlib import Path

from queue_scheduling import produce

from sync_sdk import SQLiteStore


def rss_kib() -> int:
    return int(
        next(
            line.split()[1]
            for line in Path("/proc/self/status").read_text().splitlines()
            if line.startswith("VmRSS:")
        )
    )


async def benchmark(mutations: int, producers: int) -> dict:
    counts: Counter[str] = Counter()
    with (
        tempfile.TemporaryDirectory(prefix="sync-sdk-enqueue-") as directory,
        SQLiteStore(Path(directory) / "queue.db", client_id="queue-benchmark") as store,
    ):
        store.register_entity(name="order", foreign_keys={"customer_id": "customer.id"})
        await store.run_async("pending_count")

        def trace(statement: str) -> None:
            verb = statement[:12].split()[0].upper()
            counts[verb] += 1
            if verb == "COMMIT" and counts[verb] % 1000 == 0:
                print(
                    f"{counts[verb]}/{mutations} committed",
                    file=sys.stderr,
                    flush=True,
                )

        def attach_trace(callback) -> None:
            assert store._worker_store is not None
            store._worker_store.db.set_trace_callback(callback)

        assert store._executor is not None
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(store._executor, attach_trace, trace)
        rss_before = rss_kib()
        peak_before = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        portion, remainder = divmod(mutations // 2, producers)
        started = time.perf_counter()
        per_producer = await asyncio.gather(
            *(
                produce(store, producer, portion + (producer < remainder))
                for producer in range(producers)
            )
        )
        elapsed = time.perf_counter() - started
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        rss_after = rss_kib()
        await loop.run_in_executor(store._executor, attach_trace, None)
        pending = store.pending_count()
        dependencies = store.db.execute(
            "SELECT count(*) FROM outbox_dependencies WHERE kind='inferred'"
        ).fetchone()[0]

    samples = [value for group in per_producer for value in group]
    ordered = sorted(samples)
    return {
        "workload": {
            "mutations": mutations,
            "producers": producers,
            "relationships": mutations // 2,
        },
        "enqueue": {
            "elapsed_seconds": elapsed,
            "mutations_per_second": mutations / elapsed,
            "latency_ms": {
                "mean": statistics.fmean(samples),
                "p50": statistics.median(samples),
                "p95": ordered[math.ceil(len(samples) * 0.95) - 1],
                "p99": ordered[math.ceil(len(samples) * 0.99) - 1],
                "max": ordered[-1],
            },
            "latency_samples_by_producer_ms": per_producer,
        },
        "memory_kib": {
            "rss_before": rss_before,
            "rss_after": rss_after,
            "peak_before": peak_before,
            "peak_through_enqueue": peak,
        },
        "sql": {
            "statements_by_verb": dict(counts),
            "statements": counts.total(),
            "selects": counts["SELECT"],
            "statements_per_mutation": counts.total() / mutations,
        },
        "correctness": {
            "pending_mutations": pending,
            "inferred_dependencies": dependencies,
            "passed": len(samples)
            == pending
            == counts["BEGIN"]
            == counts["COMMIT"]
            == mutations
            and dependencies == mutations // 2
            and counts["SELECT"] >= mutations,
        },
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mutations", type=int)
    parser.add_argument("--producers", type=int, default=4)
    args = parser.parse_args()
    if args.producers < 1 or args.mutations % 2 or args.mutations < 2 * args.producers:
        parser.error(
            "Supply an even mutation count with at least one pair per producer"
        )
    report = asyncio.run(benchmark(args.mutations, args.producers))
    print(json.dumps(report))
    if not report["correctness"]["passed"]:
        raise SystemExit(2)
