"""Reproducible gateway/storage throughput benchmark with correctness auditing."""

import argparse
import asyncio
import json
import os
import platform
import statistics
import tempfile
import time
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

from sqlalchemy import Column, Integer, MetaData, String, Table, func, select
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from sync_sdk import Mutation, RetryableError, SyncContext, SyncGateway
from sync_sdk.adapters.sqlalchemy import provision_partition, sync_metadata
from sync_sdk.adapters.sqlalchemy_config import SQLAlchemyConfig


def percentile(values: list[float], percentage: float) -> float:
    ordered = sorted(values)
    index = max(0, min(len(ordered) - 1, int(len(ordered) * percentage + 0.999) - 1))
    return ordered[index]


Batch = tuple[SyncContext | None, list[Mutation]]


def tenant_contexts(partitions: int) -> list[SyncContext | None]:
    """``[None]`` for the single-partition mode, else one context per tenant."""
    if partitions == 0:
        return [None]
    return [
        SyncContext(tenant_id=f"tenant-{index}", client_id="throughput-benchmark")
        for index in range(partitions)
    ]


def make_batches(
    start: int,
    count: int,
    batch_size: int,
    contexts: list[SyncContext | None],
    hot_share: float,
) -> list[Batch]:
    """Split creates into batches and assign each batch one tenant.

    Batches go round-robin over the tenants, except that with ``hot_share``
    that fraction of batches goes to the first tenant (a hot partition).
    """
    items = mutations(start, count)
    batches: list[Batch] = []
    others = contexts[1:] if hot_share else contexts
    rest = 0
    for number, index in enumerate(range(0, len(items), batch_size)):
        # Exactly hot_share of batches go to the hot tenant, evenly spread.
        if int((number + 1) * hot_share) > int(number * hot_share):
            context = contexts[0]
        else:
            context, rest = others[rest % len(others)], rest + 1
        batches.append((context, items[index : index + batch_size]))
    return batches


def mutations(start: int, count: int) -> list[Mutation]:
    created_at = datetime.now(UTC)
    return [
        Mutation(
            mutation_id=uuid4(),
            client_id="throughput-benchmark",
            entity="benchmark_items",
            entity_id=str(item),
            operation="create",
            payload={"value": f"value-{item}"},
            base_version=0,
            created_at=created_at,
        )
        for item in range(start, start + count)
    ]


async def apply_batches(
    gateway: SyncGateway,
    batches: list[Batch],
    *,
    concurrency: int,
) -> tuple[float, list[float], int, int, dict[str, int], int]:
    queue: asyncio.Queue[Batch] = asyncio.Queue()
    for batch in batches:
        queue.put_nowait(batch)
    latencies: list[float] = []
    applied_count = 0
    failed_count = 0
    retries = 0
    errors: dict[str, int] = {}

    async def apply(context: SyncContext | None, batch: list[Mutation]):
        # Retry storage conflicts as a client would; count them as data.
        nonlocal retries
        for attempt in range(20):
            try:
                if context is None:
                    return await gateway.apply_mutations(batch)
                return await gateway.apply_mutations(batch, context=context, layout=0)
            except RetryableError:
                if attempt == 19:
                    raise
                retries += 1
                await asyncio.sleep(0.005 * (attempt + 1))
        raise AssertionError("unreachable")

    async def worker() -> None:
        nonlocal applied_count, failed_count
        while True:
            try:
                context, batch = queue.get_nowait()
            except asyncio.QueueEmpty:
                return
            started = time.perf_counter()
            try:
                results = await apply(context, batch)
                if len(results) != len(batch) or any(
                    result.status != "applied" for result in results
                ):
                    raise RuntimeError("Benchmark batch was not fully applied")
                applied_count += len(batch)
            except Exception as error:  # noqa: BLE001 - failures are benchmark data
                failed_count += len(batch)
                name = type(error).__name__
                errors[name] = errors.get(name, 0) + 1
            finally:
                latencies.append((time.perf_counter() - started) * 1000)

    started = time.perf_counter()
    await asyncio.gather(*(worker() for _ in range(concurrency)))
    elapsed = time.perf_counter() - started
    return elapsed, latencies, applied_count, failed_count, errors, retries


async def read_feed(
    gateway: SyncGateway, cursor: int, context: SyncContext | None = None
) -> tuple[int, list[int]]:
    sequences: list[int] = []
    scope: dict[str, Any] = {"layout": 0}
    while True:
        if context is None:
            page = await gateway.get_changes(cursor, limit=1000)
        else:
            # A cursor is only meaningful together with its partition.
            if cursor and "partition" not in scope:
                ref = await gateway.store.partition_for(context.tenant_id)  # type: ignore[attr-defined]
                scope = {"partition": ref.partition_id, "layout": ref.layout_version}
            page = await gateway.get_changes(cursor, 1000, context=context, **scope)
        sequences.extend(change.sequence for change in page.changes)
        cursor = page.cursor
        if not page.has_more:
            return cursor, sequences


async def benchmark(
    gateway: SyncGateway,
    count_rows: Callable[[], Awaitable[int]],
    *,
    backend: str,
    mutation_count: int,
    warmup_count: int,
    batch_size: int,
    concurrency: int,
    partitions: int = 0,
    hot_share: float = 0.0,
) -> dict[str, Any]:
    contexts = tenant_contexts(partitions)
    if warmup_count:
        _, _, warmup_applied, _, warmup_errors, _ = await apply_batches(
            gateway,
            make_batches(1, warmup_count, batch_size, contexts, hot_share),
            concurrency=concurrency,
        )
    else:
        warmup_applied, warmup_errors = 0, {}
    cursors = [(await read_feed(gateway, 0, context))[0] for context in contexts]

    measured = make_batches(
        warmup_count + 1, mutation_count, batch_size, contexts, hot_share
    )
    (
        elapsed,
        latencies,
        applied_count,
        failed_count,
        errors,
        retries,
    ) = await apply_batches(gateway, measured, concurrency=concurrency)
    contiguous, read, per_partition = True, 0, []
    for context, cursor in zip(contexts, cursors, strict=True):
        final_cursor, sequences = await read_feed(gateway, cursor, context)
        contiguous &= sequences == list(range(cursor + 1, cursor + len(sequences) + 1))
        read += len(sequences)
        per_partition.append(len(sequences))
    row_count = await count_rows()
    expected_rows = warmup_applied + applied_count
    audit = {
        "applied_mutations": read,
        "business_rows": row_count,
        "feed_is_contiguous": contiguous,
        "final_cursor": final_cursor,
        "per_partition_applied": per_partition,
        "passed": read == applied_count and row_count == expected_rows and contiguous,
    }
    return {
        "schema_version": 1,
        "measured_at": datetime.now(UTC).isoformat(),
        "scope": "in-process gateway and storage adapter; excludes HTTP and client networking",
        "environment": {
            "backend": backend,
            "python": platform.python_version(),
            "system": platform.system(),
            "machine": platform.machine(),
            "logical_cpus": os.cpu_count(),
        },
        "workload": {
            "operation": "independent creates",
            "mutations": mutation_count,
            "warmup_mutations": warmup_count,
            "batch_size": batch_size,
            "concurrency": concurrency,
            "batches": len(latencies),
            "partitions": partitions,
            "hot_partition_share": hot_share,
        },
        "results": {
            "benchmark_passed": audit["passed"] and not errors and not warmup_errors,
            "elapsed_seconds": round(elapsed, 6),
            "attempted_mutations_per_second": round(mutation_count / elapsed, 2),
            "successful_mutations_per_second": round(applied_count / elapsed, 2),
            "applied_mutations": applied_count,
            "failed_mutations": failed_count,
            "batch_errors": errors,
            "warmup_batch_errors": warmup_errors,
            "transaction_retries": retries,
            "batch_latency_samples_ms": latencies,
            "batch_latency_ms": {
                "mean": round(statistics.mean(latencies), 3),
                "p50": round(percentile(latencies, 0.50), 3),
                "p95": round(percentile(latencies, 0.95), 3),
                "p99": round(percentile(latencies, 0.99), 3),
                "max": round(max(latencies), 3),
            },
        },
        "correctness_audit": audit,
    }


async def run_sql(args: argparse.Namespace) -> dict[str, Any]:
    temporary_path: str | None = None
    database_url = args.database_url
    if database_url is None:
        descriptor, temporary_path = tempfile.mkstemp(
            prefix="sync-sdk-benchmark-", suffix=".db"
        )
        os.close(descriptor)
        database_url = f"sqlite+aiosqlite:///{temporary_path}"
    url = make_url(database_url)
    if (
        url.get_backend_name() != "sqlite"
        and "test" not in (url.database or "").lower()
    ):
        raise ValueError("Benchmark database names must contain 'test'")

    engine = create_async_engine(
        database_url,
        pool_pre_ping=True,
        **(
            {}
            if url.get_backend_name() == "sqlite"
            else {"pool_size": args.concurrency, "max_overflow": 2}
        ),
    )
    metadata = MetaData()
    partitioned = args.partitions > 0
    key = [Column("tenant_id", String(64), primary_key=True)] if partitioned else []
    table = Table(
        "sync_benchmark_items",
        metadata,
        *key,
        Column("id", Integer, primary_key=True, autoincrement=False),
        Column("value", String(200), nullable=False),
    )
    config = SQLAlchemyConfig(partitioned=partitioned)
    config.register_table(
        "benchmark_items",
        table,
        fields={"value": "value"},
        tenant_column="tenant_id" if partitioned else None,
    )
    try:
        async with engine.begin() as connection:
            await connection.run_sync(metadata.drop_all)
            await connection.run_sync(sync_metadata.drop_all)
        await config.create_tables(engine)
        for context in tenant_contexts(args.partitions):
            if context is not None:
                await provision_partition(engine, context.tenant_id)
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        gateway = config.build(sessions)

        async def count_rows() -> int:
            async with sessions() as session:
                return int(
                    await session.scalar(select(func.count()).select_from(table)) or 0
                )

        return await benchmark(
            gateway,
            count_rows,
            backend=url.get_backend_name(),
            mutation_count=args.mutations,
            warmup_count=args.warmup,
            batch_size=args.batch_size,
            concurrency=args.concurrency,
            partitions=args.partitions,
            hot_share=args.hot_share,
        )
    finally:
        async with engine.begin() as connection:
            await connection.run_sync(metadata.drop_all)
            await connection.run_sync(sync_metadata.drop_all)
        await engine.dispose()
        if temporary_path is not None:
            Path(temporary_path).unlink(missing_ok=True)


async def run_mongodb(args: argparse.Namespace) -> dict[str, Any]:
    from pymongo import AsyncMongoClient

    from sync_sdk.adapters.mongodb import MongoDBConfig, provision_mongodb_partition

    client: AsyncMongoClient[dict[str, Any]] = AsyncMongoClient(args.mongodb_url)
    database = client.get_default_database()
    if "test" not in database.name.lower():
        raise ValueError("Benchmark database names must contain 'test'")

    partitioned = args.partitions > 0
    config = MongoDBConfig(metadata_prefix="sync_benchmark_", partitioned=partitioned)
    config.register_collection(
        "benchmark_items",
        "sync_benchmark_items",
        fields={"value": "value"},
        tenant_field="tenant_id" if partitioned else None,
    )
    try:
        await client.drop_database(database.name)
        await config.create_collections(database)
        for context in tenant_contexts(args.partitions):
            if context is not None:
                await provision_mongodb_partition(
                    database, context.tenant_id, metadata_prefix="sync_benchmark_"
                )
        gateway = config.build(database)

        async def count_rows() -> int:
            return await database["sync_benchmark_items"].count_documents({})

        return await benchmark(
            gateway,
            count_rows,
            backend="mongodb",
            mutation_count=args.mutations,
            warmup_count=args.warmup,
            batch_size=args.batch_size,
            concurrency=args.concurrency,
            partitions=args.partitions,
            hot_share=args.hot_share,
        )
    finally:
        await client.drop_database(database.name)
        await client.close()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    target = parser.add_mutually_exclusive_group()
    target.add_argument(
        "--database-url",
        help="SQLAlchemy URL for an empty test database; defaults to temporary SQLite",
    )
    target.add_argument(
        "--mongodb-url",
        help="MongoDB URL containing an empty test database",
    )
    parser.add_argument("--mutations", type=int, default=5000)
    parser.add_argument("--warmup", type=int, default=500)
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument(
        "--partitions",
        type=int,
        default=0,
        help="0 (default) for single-partition mode; N for N tenant partitions",
    )
    parser.add_argument(
        "--hot-share",
        type=float,
        default=0.0,
        help="Fraction of batches sent to the first tenant (uneven workload)",
    )
    parser.add_argument("--output", type=Path)
    parser.add_argument(
        "--fail-on-errors",
        action="store_true",
        help="Exit unsuccessfully when any measured batch fails",
    )
    args = parser.parse_args()
    if args.mutations < 1 or args.warmup < 0:
        parser.error("mutation counts must be positive")
    if not 1 <= args.batch_size <= 1000 or args.concurrency < 1:
        parser.error("batch size must be 1..1000 and concurrency must be positive")
    if args.partitions < 0 or not 0 <= args.hot_share < 1:
        parser.error("partitions must be >= 0 and hot-share in [0, 1)")
    if args.hot_share and args.partitions < 2:
        parser.error("hot-share needs at least two partitions")
    return args


async def main() -> None:
    args = parse_args()
    report = await run_mongodb(args) if args.mongodb_url else await run_sql(args)
    rendered = json.dumps(report, indent=2, sort_keys=True) + "\n"
    print(rendered, end="")
    if args.output is not None:
        args.output.write_text(rendered)
    if not report["correctness_audit"]["passed"] or (
        args.fail_on_errors and not report["results"]["benchmark_passed"]
    ):
        raise SystemExit(2)


if __name__ == "__main__":
    asyncio.run(main())
