# queueing-support: Durable outbox scheduling

**Branch:** `queueing-support` · **Base:** `baseline/contracts` · **Roadmap phase:** 2

## Summary

The device outbox now has a native, in-process scheduler. Mutations can
declare prerequisites, carry a priority and fairness scope, wait until a
`not_before` time, be deferred individually, be quarantined, or be cancelled
if never sent. The outbox enforces an optional admission limit. With default
options, behavior is identical to 0.2.0, and every existing test passes
unchanged.

The user guide is [`docs/scheduling.md`](../scheduling.md).

## What changed

| File | Change |
| --- | --- |
| `src/sync_sdk/scheduling/policy.py` | Pure scheduling rules, including transitive priority inheritance, classification, selection, stall detection, and payload-free diagnostic records. |
| `src/sync_sdk/store.py` | Outbox schema version 3; durable versioned entity schemas; atomic scalar/composite forward and reverse-delete inference; explicit/inferred dependency provenance; scheduling, failure, and diagnostic controls. |
| `src/sync_sdk/ports.py` | `QueueFull` exception; optional `DispatchTracking` protocol. `LocalStore` is unchanged. |
| `src/sync_sdk/client.py` | `register_entity()` configures durable scalar or composite foreign-key inference; `enqueue()` forwards scheduling options only when given; `sync_once()` calls `mark_dispatched()` before each push when the store supports it. |
| `src/sync_sdk/__init__.py` | Exports the scheduling reports and policy plus `ForeignKey`. |
| `docs/scheduling.md` | New user guide. |
| `docs/contracts.md` | Device contracts, retry policy, and F8 updated for scheduling. |
| `tests/test_scheduling_policy.py` | Unit tests for the pure rules, including priority inheritance and restoration. |
| `tests/integration/test_queue_scheduling.py` | Store, migration, restart, concurrency, relational inference, failure, and end-to-end tests against the reference gateway. |

### Outbox schema version 3

Added `outbox` columns: `entity`, `entity_id`, `scope`, `priority`,
`not_before`, `enqueued_at`, `attempts`, `dispatch_count`,
`last_dispatched_at`, `last_error`. Added the table
`outbox_dependencies (mutation_id, depends_on, kind)` and indexes on
prerequisites and on `(status, position)`. `entity_schemas` persists versioned
relationship definitions. The outbox version is stored in `metadata`.

Statuses: `pending`, `applied`, `conflict`, `rejected` (unchanged), plus
`quarantined` and `cancelled`.

## Design decisions

**Eligibility is derived, not stored.** The design lists the states
`pending → eligible → in_flight → result`. Storing "eligible" would duplicate
facts that change with time and other rows. Instead, `classify()` computes
`ready`, `deferred`, `blocked`, or `queued_behind` from stored facts on each
read.

**"In flight" is a dispatch counter, not a state.** A sent mutation stays
`pending` with `dispatch_count > 0`. After a crash it is simply pending again
with its original ID, so recovery needs no extra step. The counter exists
because a mutation that was sent may have committed: it blocks
`cancel()`, which is the rule "never discard an ambiguous-commit request".

**Record order is absolute.** The ordering domain is `(entity, entity_id)`.
Priority, aging, and scope caps choose only among the heads of ready domains,
so they can never reorder writes to one record. A delayed, blocked, or
quarantined head holds the rest of its record.

**Dependents never share a batch with their prerequisites.** A dependent is
ready only when its prerequisite's result is `applied` and persisted. Because
the gateway applies a batch in order without dependency awareness, putting
both in one batch would let a dependent apply after its prerequisite
conflicted. One `sync_once()` still sends both, in consecutive batches.

**Cycles are impossible by construction.** A prerequisite must already be in
the outbox, and a mutation cannot depend on itself. Prerequisites that are
already `conflict`, `rejected`, or `cancelled` are refused at enqueue.

**The gateway remains authoritative.** Local inference only orders registered
relationships visible in records or pending mutations. It never treats absent
local state as proof of an absent remote row and never invents cascade or
set-null writes.

**No new required `LocalStore` methods.** Custom stores keep working:
scheduling options are forwarded only when given, and dispatch tracking is an
optional, runtime-checked protocol.

**Connection-wide and per-mutation retry are separate.** The client's global
backoff is unchanged. `defer()` is per mutation and does not touch it, so a
service-wide outage cannot turn into a per-mutation retry storm.

**Admission counts unresolved work.** `max_pending` counts `pending` and
`quarantined` rows, because both occupy the device and both still need to
sync or be resolved.

## Not implemented

- Automatic poison-batch detection, for example by bisecting a failing batch.
  The gateway applies a batch atomically, so isolating one bad mutation needs
  a protocol decision. `quarantine()` and `defer()` are the manual tools.
- Retention and compaction of acknowledged rows. Pruning must respect the
  gateway's replay horizon, which is not defined yet.
- Multi-process claims, leases, and fencing.
- Periodic and adaptive policies, and queue-state telemetry metrics.
- Independent transaction groups. Every batch is still one atomic gateway call.
- A `SyncClient` wrapper for `defer()` and the other control calls; they are on
  `SQLiteStore`.

## Verification

```sh
uv run pytest -q                                   # 98 passed, 3 skipped
uv run ruff check src tests benchmarks             # passed
MYPYPATH=src uv run mypy src benchmarks/sync_throughput.py   # passed
```

The 58 tests that existed on the baseline pass unchanged, which confirms that
the default schedule is the 0.2.0 FIFO order. New tests cover the 0.2.0-file
upgrade, rows written by 0.2.0 code into an upgraded file, refusal of a newer
schema, dependency blocking and resolution, admission and replay, delay and
deferral with an injected clock, quarantine (including holding its record),
release, cancel rules, transitive stall detection, and end-to-end ordering and
dispatch tracking through the HTTP gateway. Inferred dependencies are also
checked across restart, attempted indirect cycles are rejected, and four
concurrent producers are scheduled while enqueuing 400 related mutations.

### Scenario testing

A separate, uncommitted scenario run exercised the branch beyond the unit
tests (3,028 cases, all passing after the fixes below):

- 3,000 random queues, checked against the scheduler's invariants: only ready
  items, no gaps or reordering within a record, prerequisites applied, limits
  and scope caps respected, quarantined records held, and exact FIFO under
  the default policy.
- 25 random workloads of 60 mutations each against the real SQLAlchemy
  gateway, with dependencies, priorities, scopes, and forced conflicts:
  dependents never preceded or shared a batch with their prerequisite, record
  order matched enqueue order, no mutation was sent twice, and everything left
  over was reported as stalled.
- A process killed with `os._exit` after recording a dispatch: on restart the
  same mutation ID was replayed, `cancel()` was refused, and the gateway
  applied it once.
- A 0.2.0 file with a corrupt row: the upgrade failed and left the original
  schema untouched.
- A 10,000-item backlog: `pending(100)` took about 280 ms and `summary()` about
  350 ms, consistent with the full-scan limit in
  [`docs/scheduling.md`](../scheduling.md#limits).

The scenario run found two bugs, now fixed with regression tests:

1. A quarantined mutation did not hold later mutations for its record, so an
   update could overtake its quarantined create. Quarantined items now take
   part in classification as `quarantined` and hold their record.
2. `BlockedMutation.needs_resolution` checked only direct prerequisites. A
   mutation whose prerequisite was pending but itself stuck reported `False`.
   It is now computed transitively by `scheduling.stalled()`, and
   `QueueSummary.stalled` counts such mutations.

## Merge notes

- `src/sync_sdk/__init__.py`: `kafka-relay`, `diagnostics-mvp`, and
  `partitioning` do not edit it, so no conflict is expected.
- `src/sync_sdk/client.py` and `store.py`: `partitioning` will change the
  cursor and pull path. Rebase it onto this branch after merge.
- `docs/contracts.md`: other branches do not edit it.
- Add a CHANGELOG `[Unreleased]` entry when merging: CHANGELOG is left
  untouched on roadmap branches to avoid conflicts.
