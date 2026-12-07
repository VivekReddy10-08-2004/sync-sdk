"""Drive PostgreSQL writes, checkpoint audits, and periodic SQLite resnapshots."""

import argparse
import asyncio
import json
import math
import os
import random
import resource
import tempfile
import time
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from sqlalchemy import (
    Column,
    Integer,
    MetaData,
    String,
    Table,
    func,
    inspect,
    select,
    text,
)
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

# The same workload and retry driver as the regular throughput benchmark.
from sync_throughput import Batch, apply_batches, make_batches

from sync_sdk import Mutation, RecoveryRequired, SQLiteStore, SyncClient
from sync_sdk.adapters.direct import DirectTransport
from sync_sdk.adapters.sqlalchemy import (
    changes,
    rotate_sync_epoch,
    sync_metadata,
    versions,
)
from sync_sdk.adapters.sqlalchemy_config import SQLAlchemyConfig

ENTITY = "benchmark_items"
PROJECTION = "benchmark-v1"


async def run(args, emit) -> None:
    url = make_url(args.database_url)
    if (
        url.get_backend_name() != "postgresql"
        or "test" not in (url.database or "").lower()
    ):
        raise ValueError("Use an empty PostgreSQL test database")
    engine = create_async_engine(url, pool_size=args.concurrency, max_overflow=2)
    metadata = MetaData()
    items = Table(
        "sync_benchmark_items",
        metadata,
        Column("id", Integer, primary_key=True, autoincrement=False),
        Column("value", String(200), nullable=False),
    )
    config = SQLAlchemyConfig()
    config.register_table(ENTITY, items, fields={"value": "value"})
    owned = False
    try:
        async with engine.connect() as connection:
            if await connection.run_sync(lambda db: inspect(db).get_table_names()):
                raise ValueError("Recovery benchmark requires an empty database")
            version = await connection.scalar(text("SHOW server_version"))
        owned = True
        await config.create_tables(engine)
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        gateway = config.build(sessions, snapshot_projection=PROJECTION)
        expected = {
            index: (f"value-{index}", 1) for index in range(1, args.records + 1)
        }
        seed = make_batches(1, args.records, args.batch_size, [None], 0)
        _, _, seeded, failed, _, retries = await apply_batches(
            gateway, seed, concurrency=args.concurrency
        )
        emit(
            {
                "event": "setup",
                "postgresql_version": version,
                "records_seeded": seeded,
                "failures": failed,
                "retries": retries,
            }
        )
        if seeded != args.records or failed:
            raise RuntimeError("Seed writes did not commit")
        written = seeded

        async def check(store):
            async with sessions() as session:
                server_rows = dict(
                    (await session.execute(select(items.c.id, items.c.value)))
                    .tuples()
                    .all()
                )
                server_versions = {
                    int(entity_id): value
                    for entity_id, value in (
                        await session.execute(
                            select(versions.c.entity_id, versions.c.version)
                        )
                    ).tuples()
                }
                head, tail, entries = (
                    await session.execute(
                        select(
                            func.min(changes.c.sequence),
                            func.max(changes.c.sequence),
                            func.count(),
                        )
                    )
                ).one()
                disk_bytes = await session.scalar(
                    text("SELECT pg_database_size(current_database())")
                )
            local_rows = {
                int(entity_id): (payload, value)
                for entity_id, payload, value in store.db.execute(
                    "SELECT entity_id, json_extract(payload, '$.value'), version FROM records WHERE entity=?",
                    (ENTITY,),
                )
            }
            growth = await gateway.store.storage_growth()
            audit = {
                "business_rows_match": server_rows
                == {i: value for i, (value, _) in expected.items()},
                "versions_match": server_versions
                == {i: version for i, (_, version) in expected.items()},
                "replica_matches": local_rows == expected,
                "feed_matches": (head, tail, entries, store.cursor)
                == (1, written, written, written),
                "mutation_ledger_matches": growth["processed_mutations"] == written,
                "recovery_clear": store.recovery_state is None,
                "session_pins_match": growth["snapshot_sessions"]
                == growth["retention_pins"]
                <= 4,
            }
            emit(
                {
                    "event": "audit",
                    "committed_writes": written,
                    "checks": audit,
                    "passed": all(audit.values()),
                    "server_growth": growth,
                    "postgresql_database_bytes": disk_bytes,
                    "sqlite": store.storage_growth(),
                    "peak_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                }
            )
            if not all(audit.values()):
                raise RuntimeError("Recovery workload correctness audit failed")

        rng = random.Random(args.seed)
        with (
            tempfile.TemporaryDirectory(prefix="sync-sdk-soak-") as directory,
            SQLiteStore(
                Path(directory) / "device.db", client_id="soak-observer"
            ) as store,
        ):
            client = SyncClient(
                store,
                transport=DirectTransport(gateway),
                batch_size=1000,
                max_batches=100,
            )
            await client.sync_once()
            await check(store)
            start = time.monotonic()
            next_recovery = start
            wave = 0
            while time.monotonic() - start < args.duration_seconds:
                tick = time.monotonic()
                if tick >= next_recovery:
                    await rotate_sync_epoch(engine)
                    try:
                        await client.sync_once()
                    except RecoveryRequired as error:
                        if error.reason != "epoch_changed":
                            raise
                    else:
                        raise RuntimeError("Client failed to detect epoch rotation")
                    started = time.monotonic()
                    snapshot = await client.recover(
                        projection=PROJECTION, page_size=args.page_size
                    )
                    emit(
                        {
                            "event": "recovery",
                            "elapsed_s": time.monotonic() - start,
                            "duration_s": time.monotonic() - started,
                            "records": snapshot.record_count,
                            "cursor": snapshot.high_water,
                        }
                    )
                    await check(store)
                    next_recovery += args.recovery_interval_seconds
                wave += 1
                ids = rng.sample(range(1, args.records + 1), args.updates)
                mutations = [
                    Mutation(
                        mutation_id=uuid4(),
                        client_id="throughput-benchmark",
                        entity=ENTITY,
                        entity_id=str(i),
                        operation="update",
                        payload={"value": f"wave-{wave}"},
                        base_version=expected[i][1],
                        created_at=datetime.now(UTC),
                    )
                    for i in ids
                ]
                batches: list[Batch] = [
                    (None, mutations[i : i + args.batch_size])
                    for i in range(0, len(mutations), args.batch_size)
                ]
                (
                    elapsed,
                    latencies,
                    applied,
                    failed,
                    errors,
                    retries,
                ) = await apply_batches(
                    gateway,
                    batches,
                    concurrency=args.concurrency,
                )
                emit(
                    {
                        "event": "wave",
                        "wave": wave,
                        "elapsed_s": time.monotonic() - start,
                        "write_duration_s": elapsed,
                        "applied": applied,
                        "failed": failed,
                        "batch_latency_ms": latencies,
                        "errors": errors,
                        "retries": retries,
                    }
                )
                if applied != args.updates or failed:
                    raise RuntimeError("Sustained writes did not all commit")
                for i in ids:
                    expected[i] = (f"wave-{wave}", expected[i][1] + 1)
                written += applied
                pulled = await client.sync_once()
                if pulled.pulled != applied:
                    raise RuntimeError(
                        "Client catch-up count differs from committed writes"
                    )
                await asyncio.sleep(
                    max(0, args.wave_interval_seconds - (time.monotonic() - tick))
                )
            await check(store)
            emit(
                {
                    "event": "complete",
                    "passed": True,
                    "elapsed_s": time.monotonic() - start,
                    "waves": wave,
                }
            )
    finally:
        try:
            if owned:
                async with engine.begin() as connection:
                    await connection.run_sync(metadata.drop_all)
                    await connection.run_sync(sync_metadata.drop_all)
        finally:
            await engine.dispose()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database-url", default=os.getenv("SYNC_TEST_POSTGRES_URL"))
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--duration-seconds", type=int, default=1800)
    parser.add_argument("--recovery-interval-seconds", type=int, default=600)
    parser.add_argument("--wave-interval-seconds", type=float, default=1)
    parser.add_argument("--records", type=int, default=1000)
    parser.add_argument("--updates", type=int, default=100)
    parser.add_argument("--batch-size", type=int, default=25)
    parser.add_argument("--concurrency", type=int, default=4)
    parser.add_argument("--page-size", type=int, default=100)
    parser.add_argument("--seed", type=int, default=0)
    args = parser.parse_args()
    if (
        args.database_url is None
        or not 1 <= args.records <= 10_000
        or not 1 <= args.updates <= min(args.records, 1000)
        or not 1 <= args.batch_size <= 1000
        or not 1 <= args.page_size <= 1000
        or not 1 <= args.concurrency <= 32
        or args.duration_seconds <= 0
        or args.recovery_interval_seconds < 1
        or not math.isfinite(args.wave_interval_seconds)
        or args.wave_interval_seconds <= 0
    ):
        parser.error("Invalid recovery workload parameters")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("w", encoding="utf-8") as output:

        def emit(value):
            output.write(json.dumps(value) + "\n")
            output.flush()

        emit(
            {
                "event": "configuration",
                **{
                    key: value
                    for key, value in vars(args).items()
                    if key not in {"database_url", "output"}
                },
            }
        )
        try:
            asyncio.run(run(args, emit))
        except Exception as error:
            emit(
                {"event": "failed", "passed": False, "error_type": type(error).__name__}
            )
            raise


if __name__ == "__main__":
    main()
