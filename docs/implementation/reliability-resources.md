# reliability-resources: Responsive SQLite and growth diagnostics

**Branch:** `reliability-resources` · **Base:** `reliability-verification` · **Roadmap phase:** Reliability hardening, phase 4

## Summary

`SQLiteStore` now owns one bounded, serialized worker and a second SQLite
connection created inside that worker. `SyncClient.sync_once()` routes local
storage calls through it, so queue scans, commits, and fsyncs do not run on the
application event loop. There is still only one worker writer; complete store
method transactions never interleave on that connection.

The existing synchronous APIs remain unchanged. Async applications can use
`SyncClient.enqueue_async()` to avoid blocking while enqueueing. Cancellation
stops awaiting a worker result but shields an operation already submitted, so a
running transaction finishes normally. Closing the original store drains and
closes the worker connection before returning. In-memory stores use a named
shared-memory database so both connections see the same state.

Storage-growth counters are available on local SQLite and both production
gateway adapters. [The retention contract](../retention.md) defines the future
replay boundary and explicitly keeps pruning disabled for this milestone.

## Verification

Tests deliberately slow a SQLite queue scan and verify an unrelated event-loop
ticker continues. They cancel a client while acknowledgement persistence is
running and verify the committed result after reopening. A concurrent test
interleaves 100 asynchronous enqueues with scheduler cycles and verifies every
mutation is acknowledged exactly once. Adapter tests verify growth counters.

## Compatibility and limits

- `enqueue()` remains synchronous for existing callers; async code should use
  `enqueue_async()` when event-loop latency matters.
- The worker queue is bounded at 256 submitted operations and applies
  backpressure rather than starting parallel SQLite writers.
- Server-side SQLAlchemy and MongoDB adapters were already asynchronous; their
  execution model is unchanged.
- No history is automatically deleted.

## Merge notes

Merge after `reliability-verification`.
