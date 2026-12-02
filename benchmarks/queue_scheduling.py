"""Measure SQLite enqueue contention and dependency scheduling costs."""

import argparse
import json
import statistics
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from sync_sdk import Mutation, MutationResult, SQLiteStore


def mutation(entity: str, entity_id: str, payload: dict | None = None) -> Mutation:
    return Mutation(
        mutation_id=uuid4(),
        client_id="queue-benchmark",
        entity=entity,
        entity_id=entity_id,
        operation="create",
        payload=payload or {},
        created_at=datetime.now(UTC),
    )


def p95(values: list[float]) -> float:
    return sorted(values)[max(0, int(len(values) * 0.95) - 1)]


def produce(path: Path, producer: int, count: int) -> list[float]:
    latencies = []
    with SQLiteStore(path, client_id="queue-benchmark") as store:
        store.register_entity(
            name="order", foreign_keys={"customer_id": "customer.id"}
        )
        for index in range(count):
            entity_id = f"{producer}-{index}"
            for item in (
                mutation("customer", entity_id),
                mutation("order", entity_id, {"customer_id": entity_id}),
            ):
                started = time.perf_counter()
                store.enqueue(item)
                latencies.append((time.perf_counter() - started) * 1000)
    return latencies


def benchmark(count: int, producers: int, batch_size: int) -> dict:
    with tempfile.TemporaryDirectory(prefix="sync-sdk-queue-") as directory:
        path = Path(directory) / "queue.db"
        with SQLiteStore(path, client_id="queue-benchmark"):
            pass
        started = time.perf_counter()
        with ThreadPoolExecutor(max_workers=producers) as pool:
            latency_groups = list(
                pool.map(
                    lambda producer: produce(path, producer, count // producers),
                    range(producers),
                )
            )
        enqueue_seconds = time.perf_counter() - started
        enqueue_latencies = [value for group in latency_groups for value in group]

        with SQLiteStore(path, client_id="queue-benchmark") as store:
            traversal_started = time.perf_counter()
            store.pending(batch_size)
            traversal_ms = (time.perf_counter() - traversal_started) * 1000
            scheduled = 0
            started = time.perf_counter()
            while store.pending_count():
                batch = store.pending(batch_size)
                store.acknowledge(
                    [
                        MutationResult(mutation_id=item.mutation_id, status="applied")
                        for item in batch
                    ]
                )
                scheduled += len(batch)
            scheduling_seconds = time.perf_counter() - started

    relationships = len(enqueue_latencies) // 2
    return {
        "workload": {
            "relationships": relationships,
            "mutations": len(enqueue_latencies),
            "concurrent_producers": producers,
            "batch_size": batch_size,
        },
        "enqueue": {
            "elapsed_seconds": enqueue_seconds,
            "mutations_per_second": len(enqueue_latencies) / enqueue_seconds,
            "latency_ms_mean": statistics.mean(enqueue_latencies),
            "latency_ms_p95": p95(enqueue_latencies),
        },
        "scheduler": {
            "first_graph_traversal_ms": traversal_ms,
            "elapsed_seconds": scheduling_seconds,
            "mutations_per_second": scheduled / scheduling_seconds,
        },
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--relationships", type=int, default=10_000)
    parser.add_argument("--producers", type=int, default=4)
    parser.add_argument("--batch-size", type=int, default=100)
    arguments = parser.parse_args()
    if arguments.relationships < arguments.producers or arguments.producers < 1:
        parser.error("relationships must be at least producers, and producers positive")
    print(
        json.dumps(
            benchmark(
                arguments.relationships,
                arguments.producers,
                arguments.batch_size,
            ),
            indent=2,
        )
    )
