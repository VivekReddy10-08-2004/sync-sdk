"""Measure durable SQLite enqueue to transport dispatch on a local scripted link."""

import argparse
import asyncio
import json
import math
import statistics
import tempfile
import time
from contextlib import suppress
from pathlib import Path
from uuid import UUID

from sync_sdk import ChangeBatch, MutationResult, SQLiteStore, SyncClient, SyncReport
from sync_sdk.ports import RetryableError


class MeasuredStore(SQLiteStore):
    def __init__(self, path: Path, *, client_id: str = "benchmark"):
        super().__init__(path, client_id=client_id)
        self.committed: dict[UUID, int] = {}

    def _run_worker(self, operation, args, kwargs):
        result = super()._run_worker(operation, args, kwargs)
        if operation == "enqueue":
            self.committed[args[0].mutation_id] = time.perf_counter_ns()
        return result


class Link:
    def __init__(self, store: MeasuredStore, delay: float):
        self.committed = store.committed
        self.delay = delay
        self.online = True
        self.failed = asyncio.Event()
        self.acknowledged: asyncio.Queue[SyncReport] = asyncio.Queue()
        self.attempts: list[dict[str, int | bool]] = []
        self.samples: dict[UUID, dict[str, int]] = {}

    async def push(self, batch):
        at = time.perf_counter_ns()
        self.attempts.append({"at_ns": at, "size": len(batch), "online": self.online})
        if not self.online:
            self.failed.set()
            raise RetryableError("Scripted connection interruption", retry_after=0.25)
        for mutation in batch:
            key = mutation.mutation_id
            assert key not in self.samples
            self.samples[key] = {"commit_ns": self.committed[key], "dispatch_ns": at}
        await asyncio.sleep(self.delay)
        return [
            MutationResult(
                mutation_id=mutation.mutation_id, status="applied", server_version=1
            )
            for mutation in batch
        ]

    async def pull(self, cursor, limit):
        await asyncio.sleep(self.delay)
        return ChangeBatch(changes=[], cursor=cursor, has_more=False)


class MeasuredClient(SyncClient):
    def __init__(self, store: SQLiteStore, link: Link):
        super().__init__(
            store,
            transport=link,
            batch_size=32,
            max_batches=4,
            backoff_base=0.25,
            backoff_cap=0.25,
            jitter=lambda: 0,
        )
        self.link = link

    async def sync_once(self):
        report = await super().sync_once()
        self.link.acknowledged.put_nowait(report)
        return report


async def completed(link, count):
    while count > 0:
        count -= (await link.acknowledged.get()).pushed


async def run(scenario, poll_interval, *, compact=False):
    with (
        tempfile.TemporaryDirectory(prefix="sync-sdk-dispatch-") as directory,
        MeasuredStore(Path(directory) / "device.db") as store,
    ):
        link = Link(store, delay=0 if scenario == "idle" else 0.002)
        client = MeasuredClient(store, link)
        worker = asyncio.create_task(client.run(poll_interval=poll_interval))
        numbers = iter(range(100_000))
        expected = set()
        outage_details = []
        enqueue_ms = []
        sweep_durations_ms = []
        compacted = 0
        started = time.perf_counter()

        async def enqueue():
            t0 = time.perf_counter()
            item = await client.enqueue_async(
                entity="item", entity_id=str(next(numbers)), operation="create"
            )
            enqueue_ms.append((time.perf_counter() - t0) * 1000)
            expected.add(item.mutation_id)

        async def maintain():
            nonlocal compacted
            after = 0
            while True:
                await asyncio.sleep(0.05)
                t0 = time.perf_counter()
                sweep = await store.compact_acknowledged_async(32, after)
                sweep_durations_ms.append((time.perf_counter() - t0) * 1000)
                compacted += sweep.rows_compacted
                after = sweep.last_examined_position if sweep.rows_examined == 32 else 0

        maintenance = asyncio.create_task(maintain()) if compact else None
        try:
            await link.acknowledged.get()
            if scenario == "idle":
                for index in range(24):
                    await asyncio.sleep(0.005 + (index % 4) * 0.013)
                    await enqueue()
                    await completed(link, 1)
            elif scenario == "concurrent":
                for _ in range(10):
                    await asyncio.sleep(0.025)
                    await asyncio.gather(*(enqueue() for _ in range(16)))
                    await completed(link, 16)
            elif scenario == "sustained":

                async def producer():
                    for _ in range(250):
                        await enqueue()
                        await asyncio.sleep(0.04)

                await asyncio.gather(*(producer() for _ in range(8)))
                await completed(link, 2000)
            else:
                for _ in range(6):
                    link.online = False
                    await enqueue()
                    await link.failed.wait()
                    while (await link.acknowledged.get()).retry_at is None:
                        pass
                    deadline = client._retry_deadline
                    assert deadline is not None
                    await asyncio.gather(*(enqueue() for _ in range(7)))
                    await asyncio.sleep(0.08)
                    online_ns = time.perf_counter_ns()
                    link.online = True
                    await completed(link, 8)
                    retry_ns = link.attempts[-1]["at_ns"]
                    outage_details.append(
                        {
                            "retry_deadline_monotonic_s": deadline,
                            "link_restored_ns": online_ns,
                            "first_successful_dispatch_ns": retry_ns,
                            "restore_to_dispatch_ms": (retry_ns - online_ns) / 1e6,
                        }
                    )
                    assert retry_ns / 1e9 >= deadline
                    link.failed.clear()
            assert expected == link.samples.keys()
            assert {result.mutation_id for result in store.results()} == expected
            assert store.pending_count() == 0
            if maintenance is not None:
                assert compacted > 0
        finally:
            if maintenance is not None:
                maintenance.cancel()
                with suppress(asyncio.CancelledError):
                    await maintenance
            worker.cancel()
            with suppress(asyncio.CancelledError):
                await worker
        elapsed = time.perf_counter() - started
        storage = store.storage_growth()
        storage["wal_bytes"] = (Path(directory) / "device.db-wal").stat().st_size

    samples = [
        {
            "mutation_id": str(key),
            **sample,
            "commit_to_dispatch_ms": (sample["dispatch_ns"] - sample["commit_ns"])
            / 1e6,
        }
        for key, sample in link.samples.items()
    ]
    values = sorted(sample["commit_to_dispatch_ms"] for sample in samples)
    assert values[0] >= 0
    return {
        "scenario": scenario,
        "poll_interval_seconds": poll_interval,
        "elapsed_seconds": elapsed,
        "enqueue_ms": enqueue_ms,
        "compaction_sweeps_ms": sweep_durations_ms,
        "compacted": compacted,
        "storage": storage,
        "correctness": {"passed": True, "acknowledged": len(values), "pending": 0},
        "commit_to_dispatch_ms": {
            "p50": statistics.median(values),
            "p95": values[math.ceil(len(values) * 0.95) - 1],
            "p99": values[math.ceil(len(values) * 0.99) - 1],
        },
        "samples": samples,
        "push_attempts": link.attempts,
        "interruptions": outage_details,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--poll-interval", type=float, default=1.0)
    parser.add_argument("--label", required=True)
    parser.add_argument("--compact-sustained", action="store_true")
    args = parser.parse_args()
    if not math.isfinite(args.poll_interval) or args.poll_interval <= 0:
        parser.error("poll interval must be positive and finite")

    async def main():
        for scenario in ("idle", "concurrent", "sustained", "interruption"):
            async with asyncio.timeout(90):
                result = await run(
                    scenario,
                    args.poll_interval,
                    compact=args.compact_sustained and scenario == "sustained",
                )
            print(json.dumps({"implementation": args.label, **result}), flush=True)

    asyncio.run(main())
