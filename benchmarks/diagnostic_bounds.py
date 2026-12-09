"""Measure bounded queue diagnostics against deterministic dependency backlogs."""

import argparse
import json
import time
import tracemalloc
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID

from dispatch_claim import populate

from sync_sdk import SQLiteStore


def measure(backlog: int) -> dict:
    with (
        TemporaryDirectory(prefix="sync-diagnostic-bounds-") as directory,
        SQLiteStore(
            Path(directory) / "outbox.db", client_id="measure", clock=lambda: 0
        ) as store,
    ):
        populate(store, backlog, 1024, "blocked")
        root_id = str(UUID(int=1))
        with store.db:
            store.db.execute(
                "UPDATE outbox SET status='rejected', last_error='test root' WHERE mutation_id=?",
                (root_id,),
            )
        tracemalloc.start()
        started = time.perf_counter()
        page = store.diagnostics()
        elapsed_ms = (time.perf_counter() - started) * 1000
        _, peak_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        wire_bytes = len(json.dumps(page.to_dict()).encode())
        assert len(page) <= 2048 and wire_bytes <= 1024 * 1024
        assert all(len(row.dependency_failures) <= 16 for row in page)
        assert store.pending(1)[0].mutation_id.int == backlog // 2 + 1
        return {
            "backlog": backlog,
            "elapsed_ms_instrumented": elapsed_ms,
            "peak_python_bytes": peak_bytes,
            "returned_records": len(page),
            "wire_bytes": wire_bytes,
            "complete": page.complete,
            "truncation_reasons": page.truncation_reasons,
            "correctness": True,
        }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "backlogs", nargs="*", type=int, default=[1000, 4000, 20_000, 100_000]
    )
    args = parser.parse_args()
    if min(args.backlogs) < 2:
        parser.error("each backlog must be at least two")
    for size in args.backlogs:
        print(json.dumps(measure(size)), flush=True)
